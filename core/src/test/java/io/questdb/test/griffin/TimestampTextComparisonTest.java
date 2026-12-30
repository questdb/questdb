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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import org.junit.Assert;
import org.junit.Test;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;

/**
 * A comparison of a TIMESTAMP with text that does not parse as a timestamp means the same, and fails with the same
 * error, whether interval extraction over the designated timestamp implements it, a filter above a LIMIT evaluates
 * it, the optimiser prunes or folds it, or CREATE VIEW validates it.
 */
public class TimestampTextComparisonTest extends AbstractCairoTest {
    private static final String ALL = """
            v
            1
            2
            3
            4
            5
            """;
    private static final String[] TABLES = {"x", "xn"};
    private static final String[] TEMPORAL_COLUMNS = {"t2", "tn", "d"};
    private static final String TEXT_COMPARISONS = """
            SELECT v, ? < :s lt, ? <= :s le, ? > :s gt, ? >= :s ge, ? = :s eq, ? != :s ne, :s < ? rlt, :s >= ? rge,
                ? BETWEEN :s AND :e bt
            FROM t
            """;
    private static final String[] TEXT_PREDICATES = {"? < :s", "? <= :s", "? > :s", "? >= :s", "? = :s", "? != :s", ":s < ?", "? BETWEEN :s AND :s"};
    private static final String[] TEXT_TYPES = {"STRING", "VARCHAR"};

    private static void createTables() throws Exception {
        for (String table : TABLES) {
            final String type = table.equals("x") ? "TIMESTAMP" : "TIMESTAMP_NS";
            execute("CREATE TABLE " + table + " (ts " + type + ", t2 " + type + ", v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO " + table + " VALUES " + """
                    ('2024-01-10', '2024-01-10', 1),
                    ('2024-01-31T23:00', '2024-01-31T23:00', 2),
                    ('2024-02-09', '2024-02-09', 3),
                    ('2024-03-01', '2024-03-01', 4),
                    ('2024-03-10', '2024-03-10', 5)
                    """);
        }
    }

    @Test
    public void testAlwaysInvalidText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts = 'abc'", 5, "invalid timestamp");
                assertError(table, "'abc' = ts", 0, "invalid timestamp");
                assertError(table, "ts = 'a;b'", 5, "not a timestamp, use IN keyword with intervals");
                assertError(table, "ts < 'abc'", 5, "Invalid date [str='abc']");
                assertError(table, "ts >= 'abc'", 6, "Invalid date [str='abc']");
                assertError(table, "ts BETWEEN 'abc' AND '2024'", 11, "Invalid date");
                assertError(table, "ts = 'abc' OR ts = '2024'", 5, "invalid timestamp");
                assertError(table, "ts = 'ab' || 'c'", 10, "Invalid date [str=abc]");
                assertError(table, "ts = 'abc'::symbol", 10, "Invalid date [str=abc]");
                assertError(table, "ts < 'abc'::symbol", 10, "Invalid date [str=abc]");
                assertError(table, "ts != 'a;b'::symbol", 11, "Not a date, use IN keyword with intervals");
                assertError(table, "ts != '2024-01;' || '1d'", 17, "Not a date, use IN keyword with intervals");
                assertError(table, "ts != 'abc'", 6, "invalid timestamp");
                assertError(table, "ts IN ('2024-01;1d', 'abc')", 21, "Invalid date");
                assertError(table, "ts IN ('abc', 'def')", 7, "Invalid date");
                assertError(table, "ts IN ('$today', '2024')", 7, "date variables are not supported in an element of an IN list, use them in IN with a single interval text: $today");
                assertError(table, "ts IN ('abc'::symbol, '2024')", 12, "Invalid date: abc");
            }
        });
    }

    @Test
    public void testColumnTextFailsAtTheColumn() throws Exception {
        // text a column holds that spells no instant the operand holds fails where the comparison reads the row, at the
        // column, naming the operand's type
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, s STRING, vc VARCHAR, k SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('2024-01-02', '2024-01-02', '2024-01-02', 'abc', 'äbc', 'abc', 1)");
            final String[][] columns = {{"d", "DATE"}, {"t2", "TIMESTAMP"}, {"tn", "TIMESTAMP_NS"}};
            final String[][] texts = {{"s", "STRING", "abc"}, {"vc", "VARCHAR", "äbc"}, {"k", "SYMBOL", "abc"}};
            for (String[] column : columns) {
                for (String[] text : texts) {
                    for (String predicate : new String[]{"# < $", "$ >= #", "# BETWEEN $ AND '2030'"}) {
                        final String sql = "SELECT v FROM t WHERE " + predicate.replace("#", column[0]).replace("$", text[0]);
                        assertQuery(sql).noLeakCheck().fails(sql.indexOf(text[0] + (predicate.startsWith("$") ? " " : "")),
                                "inconvertible value: `" + text[2] + "` [" + text[1] + " -> " + column[1] + "]");
                    }
                }
            }
            // an instant a DATE and a TIMESTAMP hold and a TIMESTAMP_NS does not
            execute("CREATE TABLE e (d DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, s STRING)");
            execute("INSERT INTO e VALUES ('1677-01-01', '1677-01-01', NULL, '1677-01-01')");
            assertQuery("SELECT d FROM e WHERE d = s AND t2 = s").noLeakCheck().returns("d\n1677-01-01T00:00:00.000Z\n");
            final String sql = "SELECT d FROM e WHERE tn = s";
            assertQuery(sql).noLeakCheck().fails(sql.length() - 1, "inconvertible value: `1677-01-01` [STRING -> TIMESTAMP_NS]");
        });
    }

    @Test
    public void testColumnTextReadsAsLiteralInEveryForm() throws Exception {
        // Text a STRING, VARCHAR or SYMBOL column holds, compared with a DATE, TIMESTAMP or TIMESTAMP_NS, reads on every
        // row by the rule the same text written as a literal reads by: a row keeps what the comparison with the literal
        // of its own text keeps, text finer than the column included, whether the filter runs over native or parquet
        // partitions, with the JIT or without. The equality of a SYMBOL with a TIMESTAMP reads the symbol by the
        // implicit cast, so only its other comparisons are here.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, d DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, s STRING, vc VARCHAR, k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            final String[][] rows = {
                    {"2024-01-02T00:00:00.000000000Z", "2024-01-02T00:00:00.0005Z"},
                    {"2024-01-02T00:00:00.001001001Z", "2024-01-02T00:00:00.0000005Z"},
                    {"2024-01-02T00:00:00.000000000Z", "2024-01-02T00:00:00.000000001Z"},
                    {"2024-01-01T00:00:00.000000000Z", "2024"},
                    {"2024-01-02T00:00:00.000000000Z", "2024-W01-2"},
                    {"2024-01-02T00:00:00.000000000Z", null},
                    {null, "2024-01-02"},
                    {"2024-01-02T00:00:00.001000000Z", "2024-01-02T01:00:00.001+01:00"},
                    {"2024-01-02T00:00:00.000001000Z", "2024-01-02 00:00:00.000001"},
                    {"2262-04-11T23:47:16.854775000Z", "2262-04-11T23:47:16.854775807Z"}
            };
            final StringBuilder insert = new StringBuilder("INSERT INTO t VALUES ");
            for (int i = 0; i < rows.length; i++) {
                final String instant = rows[i][0] == null ? "NULL" : "'" + rows[i][0] + "'";
                final String nanos = rows[i][0] == null ? "NULL" : instant + "::TIMESTAMP_NS";
                final String text = rows[i][1] == null ? "NULL" : "'" + rows[i][1] + "'";
                insert.append(i == 0 ? "" : ", ").append("('2024-01-0").append(i % 3 + 1).append("T00:00:0").append(i).append("', ")
                        .append(instant).append("::TIMESTAMP::DATE, ").append(instant).append("::TIMESTAMP, ").append(nanos).append(", ")
                        .append(text).append(", ").append(text).append(", ").append(text).append(", ").append(i).append(')');
            }
            execute(insert.toString());
            final String[] predicates = {
                    "# < $", "# <= $", "# > $", "# >= $", "# = $", "# != $", "$ < #", "$ >= #", "# BETWEEN $ AND '2030'",
                    "# BETWEEN '2030' AND $", "# BETWEEN '1960' AND $", "# NOT BETWEEN $ AND '2030'", "# BETWEEN $ AND $"
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int partitions = 0; partitions < 2; partitions++) {
                    if (partitions == 1) {
                        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                    }
                    for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        sqlExecutionContext.setJitMode(jit);
                        for (String column : TEMPORAL_COLUMNS) {
                            for (String predicate : predicates) {
                                final String comparison = predicate.replace("#", column);
                                final StringBuilder expected = new StringBuilder("v\n");
                                for (int i = 0; i < rows.length; i++) {
                                    printSql("SELECT v FROM t WHERE v = " + i + " AND "
                                            + comparison.replace("$", rows[i][1] == null ? "NULL" : "'" + rows[i][1] + "'"));
                                    expected.append(sink, 2, sink.length());
                                }
                                for (String text : new String[]{"s", "vc", "k"}) {
                                    if (text.equals("k") && predicate.contains("=") && !predicate.contains("<") && !predicate.contains(">")) {
                                        continue;
                                    }
                                    assertQuery("SELECT v FROM t WHERE " + comparison.replace("$", text) + " ORDER BY v")
                                            .noLeakCheck()
                                            .returns(expected.toString());
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testTextReadsTheImplicitFormsOfTheOperand() throws Exception {
        // text no timestamp literal spells reads as the implicit conversion to the operand's type reads it: an epoch
        // number in the operand's own unit, or a PostgreSQL date with a zone name; a literal, a bind variable and the
        // text of a column read alike, and a year still reads as the year
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE x2 (d DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, sd STRING, st VARCHAR, sn SYMBOL, v INT)");
            // the epoch numbers of each row's instant, in milliseconds, microseconds and nanoseconds
            final String[][] rows = {
                    {"2024-01-10T00:00:00.000000Z", "1704844800000", "1704844800000000", "1704844800000000000"},
                    {"2024-01-02T00:00:00.000000Z", "2024-01-02 UTC", "2024-01-02 UTC", "2024-01-02 UTC"},
                    {"2024-01-02T00:00:00.000000Z", "2024-01-02 Europe/Berlin", "2024-01-02 Europe/Berlin", "2024-01-02 Europe/Berlin"},
                    {"2024-01-01T00:00:00.000000Z", "2024", "2024", "2024"},
                    {"1970-01-01T00:00:00.012345Z", "12", "12345", "12345000"}
            };
            final StringBuilder insert = new StringBuilder("INSERT INTO x2 VALUES ");
            for (int i = 0; i < rows.length; i++) {
                final String instant = "'" + rows[i][0] + "'";
                insert.append(i == 0 ? "" : ", ").append('(').append(instant).append("::DATE, ").append(instant).append("::TIMESTAMP, ")
                        .append(instant).append("::TIMESTAMP_NS, '").append(rows[i][1]).append("', '").append(rows[i][2]).append("', '")
                        .append(rows[i][3]).append("', ").append(i).append(')');
            }
            execute(insert.toString());
            final String[][] filters = {
                    {"d = sd", "v\n0\n1\n3\n4\n"}, {"t2 = st", "v\n0\n1\n3\n4\n"}, {"tn = sn", "v\n0\n1\n3\n4\n"},
                    {"d > sd", "v\n2\n"}, {"t2 > st", "v\n2\n"}, {"tn > sn", "v\n2\n"}, {"st < t2", "v\n2\n"},
                    {"t2 BETWEEN st AND '2030'", "v\n0\n1\n2\n3\n4\n"},
                    // an epoch number reads in the unit of the operand it is compared with
                    {"t2 = sd", "v\n1\n3\n"}, {"tn = st", "v\n1\n3\n"}
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String[] filter : filters) {
                        assertQuery("SELECT v FROM x2 WHERE " + filter[0] + " ORDER BY v").noLeakCheck().returns(filter[1]);
                    }
                    final String[][] literals = {
                            {"d = '1704844800000'", "v\n0\n"}, {"t2 = '1704844800000000'", "v\n0\n"}, {"tn = '1704844800000000000'", "v\n0\n"},
                            {"t2 = '12345'", "v\n4\n"}, {"tn = '12345000'", "v\n4\n"}, {"d = '12'", "v\n4\n"},
                            {"t2 = '2024-01-02 UTC'", "v\n1\n2\n"}, {"tn < '2024-01-02 Europe/Berlin'", "v\n3\n4\n"}, {"t2 = '2024'", "v\n3\n"},
                            {"t2 <> '1704844800000000'", "v\n1\n2\n3\n4\n"}
                    };
                    for (String[] literal : literals) {
                        final String sql = "SELECT v FROM x2 WHERE " + literal[0] + " ORDER BY v";
                        assertQuery(sql).noLeakCheck().returns(literal[1]);
                        final int quote = literal[0].indexOf('\'');
                        final String text = literal[0].substring(quote + 1, literal[0].length() - 1);
                        for (String textType : TEXT_TYPES) {
                            final ObjList<BindVarTuple> cases = new ObjList<>();
                            cases.add(BindVarTuple.ok(text, literal[1], texts(textType, text, null)));
                            assertQuery("SELECT v FROM x2 WHERE " + literal[0].substring(0, quote) + ":s ORDER BY v").noLeakCheck().assertBinds(cases);
                        }
                    }
                    // the designated timestamp, which interval extraction reads
                    for (String table : TABLES) {
                        final String epoch = table.equals("x") ? "1704844800000000" : "1704844800000000000";
                        final String march = table.equals("x") ? "1709251200000000" : "1709251200000000000";
                        final String[][] designated = {
                                {"ts = '" + epoch + "'", "v\n1\n"},
                                {"ts != '" + epoch + "'", "v\n2\n3\n4\n5\n"},
                                {"ts BETWEEN '" + epoch + "' AND '2024-02-09'", "v\n1\n2\n3\n"},
                                {"ts BETWEEN '" + epoch + "' AND dateadd('y', 100, now())", "v\n1\n2\n3\n4\n5\n"},
                                {"ts BETWEEN dateadd('y', -100, now()) AND '" + march + "'", "v\n1\n2\n3\n4\n"},
                                {"ts NOT BETWEEN '2024-01-31' AND '" + march + "'", "v\n1\n5\n"},
                                {"ts > '2024-03-01 UTC'", "v\n5\n"},
                                {"ts <= '2024-01-11 Europe/Berlin'", "v\n1\n"},
                                {"ts BETWEEN '2024-01-31 Europe/Berlin' AND '2024-02-01 UTC'", "v\n2\n"}
                        };
                        for (String[] filter : designated) {
                            assertQuery("SELECT v FROM " + table + " WHERE " + filter[0] + " ORDER BY v").noLeakCheck().returns(filter[1]);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testColumnTextReadsDateForms() throws Exception {
        // A DATE reads the epoch milliseconds and zone names that text a column holds spells, as the literal does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, s STRING, vc VARCHAR, k SYMBOL, v INT)");
            final String[] texts = {"1704844800000", "2024-01-02 UTC", "2024-01-02 Europe/Berlin", "0", "-1", "2024-01-02T00:00:00.0005Z", null};
            final String[] dates = {"2024-01-10", "2024-01-02", "2024-01-01T23:00", "1970-01-01", "1969-12-31T23:59:59.999", "2024-01-02", "2024-01-02"};
            final StringBuilder insert = new StringBuilder("INSERT INTO t VALUES ");
            for (int i = 0; i < texts.length; i++) {
                final String text = texts[i] == null ? "NULL" : "'" + texts[i] + "'";
                insert.append(i == 0 ? "" : ", ").append("('").append(dates[i]).append("', ").append(text).append(", ").append(text)
                        .append(", ").append(text).append(", ").append(i).append(')');
            }
            execute(insert.toString());
            for (String predicate : new String[]{"d = $", "d != $", "d < $", "d <= $", "d > $", "$ >= d", "d BETWEEN $ AND '2030'", "d BETWEEN '2030' AND $"}) {
                final StringBuilder expected = new StringBuilder("v\n");
                for (int i = 0; i < texts.length; i++) {
                    printSql("SELECT v FROM t WHERE v = " + i + " AND " + predicate.replace("$", texts[i] == null ? "NULL" : "'" + texts[i] + "'"));
                    expected.append(sink, 2, sink.length());
                }
                for (String text : new String[]{"s", "vc", "k"}) {
                    if (text.equals("k") && predicate.contains("=") && !predicate.contains("<") && !predicate.contains(">")) {
                        continue;
                    }
                    assertQuery("SELECT v FROM t WHERE " + predicate.replace("$", text)).noLeakCheck().returns(expected.toString());
                }
            }
            // the rows of the equality, from the text written in place: each DATE spells the instant of its text but the last
            assertQuery("SELECT v FROM t WHERE d = s").noLeakCheck().returns("v\n0\n1\n2\n3\n4\n");
        });
    }

    @Test
    public void testComparedInstantReadsVarcharAsString() {
        final String[] texts = {
                "2024", "2024-01-02", "2024-01-02T10:11:12.123Z", "2024-01-02T10:11:12.123456Z", "2024-01-02T10:11:12.1234567Z",
                "2024-01-02T10:11:12.123456789+01:00", "1677-09-21T00:12:43.145224191Z", "1677-09-21T00:12:43.145224193Z",
                "2262-04-11T23:47:16.854775807Z", "2262-04-11T23:47:16.854775808Z", "1677-01-01", "9999-12-31T23:59:59.999999Z",
                "2024-W01-2", "1704844800000", "2024-01-02 UTC", "2024-01-02 Europe/Berlin", "", "abc", "äö", "2024-01-02Tä",
                "2024-01-02T10:11:12.1234567ä", "ä2024-01-02", "٢٠٢٤-01-02", "2024-01-02T10:11:12.123456789123Z"
        };
        final TimestampDriver[] drivers = {MillisTimestampDriver.INSTANCE, MicrosTimestampDriver.INSTANCE, NanosTimestampDriver.INSTANCE};
        final ComparedInstant string = new ComparedInstant();
        final ComparedInstant varchar = new ComparedInstant();
        for (TimestampDriver driver : drivers) {
            for (String text : texts) {
                boolean isStringRead;
                try {
                    string.ofText(driver, text);
                    isStringRead = true;
                } catch (NumericException e) {
                    isStringRead = false;
                }
                try {
                    varchar.ofText(driver, new Utf8String(text));
                    Assert.assertTrue(text, isStringRead);
                    Assert.assertEquals(text, string.getType(), varchar.getType());
                    Assert.assertEquals(text, string.getValue(), varchar.getValue());
                } catch (NumericException e) {
                    Assert.assertFalse(text, isStringRead);
                }
            }
            Assert.assertEquals(Numbers.LONG_NULL, string.ofText(driver, (CharSequence) null).getValue());
            Assert.assertEquals(driver.getTimestampType(), string.getType());
            Assert.assertEquals(Numbers.LONG_NULL, varchar.ofText(driver, (Utf8String) null).getValue());
            Assert.assertEquals(driver.getTimestampType(), varchar.getType());
        }
        final long nanos = Instant.parse("2024-01-02T10:11:12.123456789Z").getEpochSecond() * 1_000_000_000L + 123_456_789L;
        Assert.assertEquals(nanos, varchar.ofText(MicrosTimestampDriver.INSTANCE, new Utf8String("2024-01-02T10:11:12.123456789Z")).getValue());
        Assert.assertEquals(ColumnType.TIMESTAMP_NANO, varchar.getType());
        Assert.assertEquals(nanos / 1_000 + 1, varchar.getCeil(MicrosTimestampDriver.INSTANCE));
        Assert.assertEquals(nanos / 1_000_000, varchar.getFloor(MillisTimestampDriver.INSTANCE));
        // the nanosecond range ends at 2262-04-11T23:47:16.854775807Z, so a later instant of 2262 reads in microseconds
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, varchar.ofText(NanosTimestampDriver.INSTANCE, new Utf8String("2262-04-11T23:47:16.854775808Z")).getType());
        Assert.assertEquals(1_704_844_800_000L, varchar.ofText(MillisTimestampDriver.INSTANCE, new Utf8String("1704844800000")).getValue());
        Assert.assertEquals(ColumnType.DATE, varchar.getType());
        // a TIMESTAMP literal types at nanoseconds only for a fraction finer than microseconds the nanosecond range holds
        final String[][] literals = {
                {"2024-01-02T10:11:12.123456789Z", "TIMESTAMP_NS"}, {"2024-01-02T10:11:12.123456Z", "TIMESTAMP"},
                {"2262-04-11T23:47:16.854775807Z", "TIMESTAMP_NS"}, {"2262-04-11T23:47:16.854775808Z", "TIMESTAMP"},
                {"1677-09-21T00:12:43.145224193Z", "TIMESTAMP_NS"}, {"1677-09-21T00:12:43.145224192Z", "TIMESTAMP"},
                {"1600-01-01T00:00:00.000000001Z", "TIMESTAMP"}, {"2024-01-02 10:11:12.1234567 UTC", "TIMESTAMP"}, {"", "TIMESTAMP"}
        };
        for (String[] literal : literals) {
            Assert.assertEquals(literal[0], ColumnType.typeOf(literal[1]), ComparedInstant.getAdaptiveTimestampType(literal[0], ColumnType.TIMESTAMP_MICRO));
        }
        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, ComparedInstant.getAdaptiveTimestampType(null, ColumnType.TIMESTAMP_MICRO));
        Assert.assertTrue(ComparedInstant.isBeyondNanoRange(1677));
        Assert.assertTrue(ComparedInstant.isBeyondNanoRange(2262));
        Assert.assertFalse(ComparedInstant.isBeyondNanoRange(1678));
        Assert.assertFalse(ComparedInstant.isBeyondNanoRange(2261));
    }

    @Test
    public void testConvertedLiteralKeepsItsTextInPlan() throws Exception {
        // a constant the binder reads from a timestamp literal shows the literal, in every comparison and in either
        // order of BETWEEN bounds; an epoch number, a zone date, NULL text and a literal the operand cannot hold show
        // the value, but for an IN member the key cannot hold, which stays at its own precision beside a runtime text
        // that would otherwise read alone as intervals; 1704153600000000 is 2024-01-02, 1704240000000000 is 2024-01-03
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k TIMESTAMP, n TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01', '2024-01-01', '2024-01-01', 1),
                        ('2024-01-02', '2024-01-02', '2024-01-02', 2),
                        ('2024-01-02T12:00', '2024-01-02T12:00', '2024-01-02T12:00', 3),
                        ('2024-01-03', '2024-01-03', '2024-01-03', 4),
                        ('2024-01-04', '2024-01-04', '2024-01-04', 5)
                    """);
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-03");
            final String[][] cases = {
                    {"k = '2024-01-02'", "k", "k = '2024-01-02'::TIMESTAMP", "2"},
                    {"k != '2024-01-02'", "k", "k != '2024-01-02'::TIMESTAMP", "1,3,4,5"},
                    {"k < '2024-01-02T00:00:00.000001Z'", "k", "k < '2024-01-02T00:00:00.000001Z'::TIMESTAMP", "1,2"},
                    {"k >= '2024-01-02'", "k", "k >= '2024-01-02'::TIMESTAMP", "2,3,4,5"},
                    {"'2024-01-02' <= k", "k", "'2024-01-02'::TIMESTAMP <= k", "2,3,4,5"},
                    {"k BETWEEN '2024-01-02' AND '2024-01-03'", "k", "between(k, '2024-01-02'::TIMESTAMP, '2024-01-03'::TIMESTAMP)", "2,3,4"},
                    {"k BETWEEN '2024-01-03' AND '2024-01-02'", "k", "between(k, '2024-01-03'::TIMESTAMP, '2024-01-02'::TIMESTAMP)", "2,3,4"},
                    {"k BETWEEN '2024-01-02' AND '2024-01-02'", "k", "between(k, '2024-01-02'::TIMESTAMP, '2024-01-02'::TIMESTAMP)", "2"},
                    {"k NOT BETWEEN '2024-01-02' AND '2024-01-03'", "k", "not(between(k, '2024-01-02'::TIMESTAMP, '2024-01-03'::TIMESTAMP))", "1,5"},
                    {"ts BETWEEN '2024-01-02' AND '2024-01-03'", "ts", "between(ts, '2024-01-02'::TIMESTAMP, '2024-01-03'::TIMESTAMP)", "2,3,4"},
                    {"k BETWEEN '2024-01-02' AND ts", "ts, k", "between(k, '2024-01-02'::TIMESTAMP, ts)", "1,2,3,4,5"},
                    {"k BETWEEN '2024-01-02T00:00:00.0000005Z' AND ts", "ts, k", "between(k, '2024-01-02T00:00:00.0000005Z'::TIMESTAMP_NS, ts)", "1,2,3,4,5"},
                    {"n BETWEEN '2024-01-02' AND '2024-01-03T00:00:00.000000001Z'", "n",
                            "between(n, '2024-01-02'::TIMESTAMP_NS, '2024-01-03T00:00:00.000000001Z'::TIMESTAMP_NS)", "2,3,4"},
                    {"n BETWEEN '2024-01-03T00:00:00.000000001Z' AND '2024-01-02'", "n",
                            "between(n, '2024-01-03T00:00:00.000000001Z'::TIMESTAMP_NS, '2024-01-02'::TIMESTAMP_NS)", "2,3,4"},
                    {"k IN ('2024-01-02', '2024-01-03')", "k", "in(k, '2024-01-02'::TIMESTAMP, '2024-01-03'::TIMESTAMP)", "2,4"},
                    {"k NOT IN ('2024-01-02', '2024-01-03')", "k", "not(in(k, '2024-01-02'::TIMESTAMP, '2024-01-03'::TIMESTAMP))", "1,3,5"},
                    {"n IN ('2024-01-02', '2024-01-03T00:00:00.000000001Z')", "n",
                            "in(n, '2024-01-02'::TIMESTAMP_NS, '2024-01-03T00:00:00.000000001Z'::TIMESTAMP_NS)", "2"},
                    {"CASE k WHEN '2024-01-02' THEN true ELSE false END", "k", "switch(k, '2024-01-02', true, false)", "2"},
                    {"'2024-01-02'::SYMBOL = k", "k", "'2024-01-02' = k", "2"},
                    {"k = '2024-01-02'::SYMBOL", "k", "k = '2024-01-02'", "2"},
                    {"k = '1704153600000000'", "k", "k = 1704153600000000::TIMESTAMP", "2"},
                    {"k = '2024-01-02 UTC'", "k", "k = 1704153600000000::TIMESTAMP", "2"},
                    {"k < '2024-01-02T00:00:00.0000005Z'", "k", "k < 1704153600000001::TIMESTAMP", "1,2"},
                    {"k <= '2024-01-02T00:00:00.0000005Z'", "k", "k <= 1704153600000000::TIMESTAMP", "1,2"},
                    {"k = NULL::STRING", "k", "k = null::TIMESTAMP", ""},
                    {"k BETWEEN '1704153600000000' AND '2024-01-03'", "k", "between(k, 1704153600000000::TIMESTAMP, '2024-01-03'::TIMESTAMP)", "2,3,4"},
                    {"k BETWEEN '2024-01-03' AND '2024-01-02 UTC'", "k", "between(k, '2024-01-03'::TIMESTAMP, 1704153600000000::TIMESTAMP)", "2,3,4"},
                    {"k BETWEEN '2024-01-03' AND '2024-01-02T00:00:00.0000005Z'", "k", "between(k, '2024-01-03'::TIMESTAMP, 1704153600000001::TIMESTAMP)", "3,4"},
                    {"k BETWEEN '2024-01-02' AND '2024-01-03T00:00:00.0000005Z'", "k", "between(k, '2024-01-02'::TIMESTAMP, 1704240000000000::TIMESTAMP)", "2,3,4"},
                    {"k IN ('2024-01-02', '1704240000000000')", "k", "in(k, '2024-01-02'::TIMESTAMP, 1704240000000000::TIMESTAMP)", "2,4"},
                    {"k IN ('2024-01-02T00:00:00.0000005Z', $1)", "k", "in(k, '2024-01-02T00:00:00.0000005Z'::TIMESTAMP_NS, $1)", "4"}
            };
            for (String[] c : cases) {
                final String query = "SELECT v FROM t WHERE " + c[0];
                assertQuery(query)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Project
                                  columns: [v]
                                  Filter
                                    predicate: #predicate
                                    Scan
                                      table: t
                                      columns: [v, #columns]
                                """.replace("#predicate", c[2]).replace("#columns", c[1]));
                assertQuery(query).noLeakCheck().returns(c[3].isEmpty() ? "v\n" : "v\n" + c[3].replace(',', '\n') + "\n");
            }
        });
    }

    @Test
    public void testProjectedConstantTextReadsAsLiteral() throws Exception {
        // a constant column a sub-query projects reads, compared with a TIMESTAMP or DATE above it, as the same text
        // written there as a literal, whether or not the optimiser puts the constant in place of the column
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-02T00:00:00.000Z', '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', 1),
                        ('2024-01-02T00:00:00.001Z', '2024-01-02T00:00:00.000001Z', '2024-01-02T00:00:00.000000001Z', 2),
                        (NULL, NULL, NULL, 3)
                    """);
            final String[][] texts = {
                    {"d", "2024-01-02T00:00:00.0005Z"}, {"t2", "2024-01-02T00:00:00.0000005Z"}, {"tn", "2024-01-02T00:00:00.000000001Z"},
                    {"d", "1704153600001"}, {"d", "2024-01-02 UTC"}
            };
            for (String[] text : texts) {
                for (String predicate : new String[]{"# < s", "# <= s", "# > s", "# >= s", "# = s", "# != s", "s < #", "# BETWEEN s AND '2030'"}) {
                    final String comparison = predicate.replace("#", text[0]);
                    printSql("SELECT v FROM t WHERE " + comparison.replace("s", "'" + text[1] + "'"));
                    final String expected = sink.toString();
                    for (String cast : new String[]{"", "::VARCHAR"}) {
                        assertQuery("SELECT v FROM (SELECT d, t2, tn, v, '" + text[1] + "'" + cast + " s FROM t) WHERE " + comparison)
                                .noLeakCheck()
                                .returns(expected);
                    }
                }
            }
            // half a millisecond after the first row: the text is no millisecond the first row holds
            assertQuery("SELECT v FROM (SELECT d, v, '2024-01-02T00:00:00.0005Z' s FROM t) WHERE d < s").noLeakCheck().returns("v\n1\n");
        });
    }

    @Test
    public void testDateComparisonReportsParserErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertError("xd", "d BETWEEN 'abc' AND '2014'", 10, "Invalid date [str=abc]");
            assertError("xd", "d BETWEEN '2014' AND 'abc'", 21, "Invalid date [str=abc]");
            assertError("xd", "d < 'abc'", 4, "Invalid date [str=abc]");
            assertError("xd", "'abc' >= d", 0, "Invalid date [str=abc]");
            assertError("xd", "d = 'abc'", 4, "Invalid date [str=abc]");
            assertError("xd", "d != 'abc'", 5, "Invalid date [str=abc]");
            assertError("xd", "d IN ('2014', 'abc')", 14, "Invalid date: abc");
        });
    }

    @Test
    public void testInEpochAndZoneLiteralsReadAsComparisons() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO xd VALUES ('2024-01-10', '2024-01-10', 1), ('2024-01-11', '2024-01-11', 2), (NULL, '2024-01-12', 3)");
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String table : TABLES) {
                        // the instant of v = 1, 2024-01-10, as an epoch number in the unit of the table's timestamps, and the
                        // instant of v = 2 as a PostgreSQL date with a zone name
                        final String epoch = table.equals("x") ? "1704844800000000" : "1704844800000000000";
                        final String zone = "2024-01-31 23:00:00UTC";
                        for (String key : new String[]{"ts", "t2"}) {
                            // the IN, the comparisons it reads its text as, and the rows
                            final String[][] cases = {
                                    {"? IN '" + epoch + "'", "? = '" + epoch + "'", "v\n1\n"},
                                    {"? IN ('" + epoch + "')", "? = '" + epoch + "'", "v\n1\n"},
                                    {"? NOT IN '" + epoch + "'", "? != '" + epoch + "'", "v\n2\n3\n4\n5\n"},
                                    {"? IN ('" + epoch + "', '2024-03')", "? = '" + epoch + "' OR ? = '2024-03-01'", "v\n1\n4\n"},
                                    {"? IN '" + zone + "'", "? = '" + zone + "'", "v\n2\n"},
                                    {"? IN ('" + zone + "', '" + epoch + "')", "? = '" + zone + "' OR ? = '" + epoch + "'", "v\n1\n2\n"},
                                    {"? NOT IN ('" + zone + "', '" + epoch + "')", "? != '" + zone + "' AND ? != '" + epoch + "'", "v\n3\n4\n5\n"}
                            };
                            for (String[] c : cases) {
                                final String sql = "SELECT v FROM " + table + " WHERE " + c[0].replace("?", key);
                                assertQuery(sql).noLeakCheck().returns(c[2]);
                                assertSqlCursors("SELECT v FROM " + table + " WHERE " + c[1].replace("?", key), sql);
                            }
                        }
                    }
                    // over a DATE, an epoch number reads in milliseconds and a zone date reads as the DATE it spells
                    final String[][] dates = {
                            {"d IN '2024-01-11 UTC'", "d = '2024-01-11 UTC'", "v\n2\n"},
                            {"d IN ('2024-01-11 UTC', '1704844800000')", "d = '2024-01-11 UTC' OR d = '1704844800000'", "v\n1\n2\n"},
                            {"d NOT IN ('2024-01-11 UTC')", "d != '2024-01-11 UTC'", "v\n1\n3\n"}
                    };
                    for (String[] c : dates) {
                        final String sql = "SELECT v FROM xd WHERE " + c[0];
                        assertQuery(sql).noLeakCheck().returns(c[2]);
                        assertSqlCursors("SELECT v FROM xd WHERE " + c[1], sql);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testInEpochNumberOutsideTimestampLiteral() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO xd VALUES ('2024-01-10', '2024-01-10', 1), ('2024-01-11', '2024-01-11', 2), (NULL, '2024-01-12', 3)");
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String table : TABLES) {
                        final String epoch = table.equals("x") ? "1704844800000000" : "1704844800000000000";
                        for (String key : new String[]{"ts", "t2"}) {
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " IN '" + epoch + "'::VARCHAR").noLeakCheck().returns("v\n1\n");
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " IN concat('" + epoch.substring(0, 10) + "', '" + epoch.substring(10) + "')")
                                    .noLeakCheck()
                                    .returns("v\n1\n");
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " NOT IN '" + epoch + "'::VARCHAR").noLeakCheck().returns("v\n2\n3\n4\n5\n");
                            final String foldedList = "('2024-03-01', concat('" + epoch.substring(0, 10) + "', '" + epoch.substring(10) + "'))";
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " IN " + foldedList).noLeakCheck().returns("v\n1\n4\n");
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " NOT IN " + foldedList).noLeakCheck().returns("v\n2\n3\n5\n");
                        }
                        assertQuery("SELECT v FROM " + table + " WHERE t2 IN '" + epoch + "#Wed'").noLeakCheck().returns("v\n1\n");
                        assertQuery("SELECT v FROM " + table + " WHERE t2 IN ('2024-01-10', '2024-02-09')").noLeakCheck().returns("v\n1\n3\n");
                        bindVariableService.clear();
                        bindVariableService.setStr(0, epoch);
                        assertQuery("SELECT v FROM " + table + " WHERE t2 IN $1").noLeakCheck().returns("v\n1\n");
                        bindVariableService.clear();
                    }
                    // epoch text over a DATE key reads milliseconds, as a DATE reads a number: 2024-01-10
                    assertQuery("SELECT v FROM xd WHERE d IN '1704844800000'").noLeakCheck().returns("v\n1\n");
                    assertQuery("SELECT v FROM xd WHERE d IN ('1704844800000')").noLeakCheck().returns("v\n1\n");
                    assertQuery("SELECT v FROM xd WHERE d NOT IN '1704844800000'").noLeakCheck().returns("v\n2\n3\n");
                    assertQuery("SELECT v FROM xd WHERE d IN ('1704844800000', '2024-01-11')").noLeakCheck().returns("v\n1\n2\n");
                    assertQuery("SELECT v FROM xd WHERE d IN ('1704844800000', '2024-01-11;1d')").noLeakCheck().returns("v\n1\n2\n");
                    assertQuery("SELECT v FROM xd WHERE d NOT IN ('1704844800000', '2024-01-11;1d')").noLeakCheck().returns("v\n3\n");
                    assertQuery("SELECT v FROM xd WHERE d IN '1704844800000'::SYMBOL").noLeakCheck().returns("v\n1\n");
                    assertQuery("SELECT v FROM xd WHERE d = 1704844800000").noLeakCheck().returns("v\n1\n");
                    // microseconds read as milliseconds spell a date some fifty thousand years later
                    assertQuery("SELECT v FROM xd WHERE d IN '1704844800000000'").noLeakCheck().returns("v\n");
                    assertQuery("SELECT v FROM xd WHERE d IN ('1704844800000000', '2024-01-11')").noLeakCheck().returns("v\n2\n");
                    for (String textType : TEXT_TYPES) {
                        final ObjList<BindVarTuple> cases = new ObjList<>();
                        cases.add(BindVarTuple.ok("epoch milliseconds", "v\n1\n", bindVariableService -> bindText(bindVariableService, textType, 0, "1704844800000")));
                        cases.add(BindVarTuple.ok("epoch microseconds", "v\n", bindVariableService -> bindText(bindVariableService, textType, 0, "1704844800000000")));
                        cases.add(BindVarTuple.ok("date", "v\n2\n", bindVariableService -> bindText(bindVariableService, textType, 0, "2024-01-11")));
                        assertQuery("SELECT v FROM xd WHERE d IN $1").noLeakCheck().assertBinds(cases);
                        assertQuery("SELECT v FROM xd WHERE d = $1").noLeakCheck().assertBinds(cases);
                    }
                    assertQuery("SELECT v FROM xd WHERE d = '1704844800000'").noLeakCheck().returns("v\n1\n");
                    assertQuery("SELECT v FROM xd WHERE d = '1704844800000000'").noLeakCheck().returns("v\n");
                    assertQuery("SELECT v FROM xd WHERE d IN NULL::VARCHAR").noLeakCheck().returns("v\n3\n");
                    assertQuery("SELECT v FROM xd WHERE d NOT IN NULL::VARCHAR").noLeakCheck().returns("v\n1\n2\n");
                    for (String text : new String[]{"' 1704844800000000'", "'1704844800000000@+01:00'"}) {
                        final String sql = "SELECT v FROM xd WHERE d IN " + text + "::VARCHAR";
                        assertQuery(sql).noLeakCheck().fails(sql.indexOf("::"), "Invalid date: 1704844800000000");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testNonAsciiVarcharText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts = 'äö'::varchar", 9, "Invalid date [str=äö]");
                assertError(table, "ts < 'äö'::varchar", 9, "Invalid date [str=äö]");
                assertError(table, "ts IN ('2024'::varchar, 'äö'::varchar)", 28, "Invalid date: äö");
            }
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertError("xd", "d IN ('2014'::varchar, 'äö'::varchar)", 27, "Invalid date: äö");
        });
    }

    @Test
    public void testOneCharacterText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts = 'a'", 5, "invalid timestamp");
                assertError(table, "'a' = ts", 0, "invalid timestamp");
                assertQuery("SELECT v FROM " + table + " WHERE ts != '1'").noLeakCheck().returns("v\n1\n2\n3\n4\n5\n");
                assertError(table, "ts = ';'", 5, "not a timestamp, use IN keyword with intervals");
                assertError(table, "ts < 'a'", 5, "Invalid date [str='a']");
                assertQuery("SELECT v FROM " + table + " WHERE ts >= '1'").noLeakCheck().returns("v\n1\n2\n3\n4\n5\n");
                assertQuery("SELECT v FROM " + table + " WHERE ts < '1'").noLeakCheck().returns("v\n");
                assertError(table, "t2 > 'a'", 5, "Invalid date [str='a']");
                assertError(table, "ts IN ('2024', 'a')", 15, "Invalid date");
                assertError(table, "ts IN ('a')", 7, "Invalid date");
                assertError(table, "ts NOT IN ('2024', 'a')", 19, "Invalid date");
                assertError(table, "ts BETWEEN 'a' AND 'b'", 11, "Invalid date");
                assertError(table, "ts BETWEEN '2024' AND 'b'", 22, "Invalid date");
            }
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertError("xd", "d = 'a'", 4, "Invalid date [str=a]");
            assertError("xd", "d < 'a'", 4, "Invalid date [str=a]");
            assertError("xd", "d IN ('2014', 'a')", 14, "Invalid date: a");
            assertError("xd", "d BETWEEN 'a' AND '2014'", 10, "Invalid date [str=a]");
            assertQuery("SELECT 'a' = 'a' eq, 'a'::char c, 'a' < 'b' lt")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            eq	c	lt
                            true	a	true
                            """);
        });
    }

    @Test
    public void testPartialTimestampText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertSameOnEveryPath(table, "ts != '2024-01'", ALL,
                        "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "'2024-01' <> ts", ALL,
                        "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-01'::varchar", ALL,
                        "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-01-31T23'", """
                        v
                        1
                        3
                        4
                        5
                        """, "[(\"MIN\",\"2024-01-31T22:59:59.999999Z\"),(\"2024-01-31T23:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-03'", """
                        v
                        1
                        2
                        3
                        5
                        """, "[(\"MIN\",\"2024-02-29T23:59:59.999999Z\"),(\"2024-03-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-03-01T00:00:00.000000Z'", """
                        v
                        1
                        2
                        3
                        5
                        """, "[(\"MIN\",\"2024-02-29T23:59:59.999999");
                assertQuery("SELECT v FROM " + table + " WHERE ts != '2024-01'::symbol").noLeakCheck().returns(ALL);
                assertQuery("SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE ts != '2024-01'::symbol").noLeakCheck().returns(ALL);
                assertQuery("SELECT v FROM " + table + " WHERE t2 != '2024-01'::symbol").noLeakCheck().returns(ALL);
                assertSameOnEveryPath(table, "ts = '2024-03-01'", """
                        v
                        4
                        """, "[(\"2024-03-01T00:00:00.000000Z\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts = '2024-01'", "v\n", "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts IN '2024-01'", """
                        v
                        1
                        2
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-31T23:59:59.999999Z\")]");
                assertSameOnEveryPath(table, "ts IN ('2024-01')", """
                        v
                        1
                        2
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-31T23:59:59.999999Z\")]");
                assertSameOnEveryPath(table, "ts NOT IN '2024-01'", """
                        v
                        3
                        4
                        5
                        """, "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-02-01T00:00:00.000000Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts IN ('2024-01', '2024-03-01')", """
                        v
                        4
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-01T00:00:00.000000Z\"),(\"2024-03-01T00:00:00.000000Z\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts NOT IN ('2024-01', '2024-03-01')", """
                        v
                        1
                        2
                        3
                        5
                        """, "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"2024-02-29T23:59:59.999999Z\"),(\"2024-03-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts BETWEEN '2024-01' AND '2024-03'", """
                        v
                        1
                        2
                        3
                        4
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts <= '2024-03'", """
                        v
                        1
                        2
                        3
                        4
                        """, "[(\"MIN\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts > '2024-01-31T23'", """
                        v
                        3
                        4
                        5
                        """, "[(\"2024-01-31T23:00:00.000001Z\",\"MAX\")]");
            }
        });
    }

    @Test
    public void testExclusionOfIntervalText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts != '2024-01;1d'", 6, "not a timestamp, use IN keyword with intervals");
                assertError(table, "ts <> '2024-01;1d'", 6, "not a timestamp, use IN keyword with intervals");
                assertError(table, "'2024-01;1d' != ts", 0, "not a timestamp, use IN keyword with intervals");
                assertError(table, "t2 != '2024-01;1d'", 6, "not a timestamp, use IN keyword with intervals");
                assertError(table, "dateadd('d', 1, ts) != '2024-01;1d'", 23, "not a timestamp, use IN keyword with intervals");
                assertSameOnEveryPath(table, "ts NOT IN '2024-01;1d'", """
                        v
                        3
                        4
                        5
                        """, "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-02-01T00:00:00.000000Z\",\"MAX\")]");
            }
        });
    }

    @Test
    public void testNegatedEqualityMatchesExclusion() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                final String expected = """
                        v	b
                        1	true
                        2	true
                        3	true
                        4	false
                        5	true
                        """;
                assertQuery("SELECT v, NOT (ts = '2024-03') b FROM " + table).noLeakCheck().expectSize().returns(expected);
                assertQuery("SELECT v, ts != '2024-03' b FROM " + table).noLeakCheck().expectSize().returns(expected);
                assertQuery("SELECT v FROM " + table + " WHERE NOT (ts = '2024-03')").noLeakCheck().returns("""
                        v
                        1
                        2
                        3
                        5
                        """);
            }
        });
    }

    @Test
    public void testInListOfIntervalText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String inside = """
                    v
                    1
                    2
                    4
                    """;
            final String outside = """
                    v
                    3
                    5
                    """;
            for (String table : TABLES) {
                assertSameEverywhere(table, "ts IN ('2024-01;1d', '2024-03-01')", inside, "intervals: [(\"2024-01-01T00:00:00.000000");
                assertSameEverywhere(table, "ts IN ('2024-01;1d'::varchar, '2024-03-01')", inside, "intervals: [(\"2024-01-01T00:00:00.000000");
                assertSameEverywhere(table, "ts NOT IN ('2024-01;1d', '2024-03-01')", outside, "intervals: [(\"MIN\",\"2023-12-31T23:59:59.999999");
                assertSameEverywhere(table, "ts IN ('2024-01;1d'::symbol)", """
                        v
                        1
                        2
                        """, "intervals: [(\"2024-01-01T00:00:00.000000");
                assertQuery("SELECT v FROM " + table + " WHERE t2 IN ('2024-01;1d', '2024-03-01')").noLeakCheck().returns(inside);
                assertQuery("SELECT v FROM " + table + " WHERE t2 IN ('2024-01;1d'::symbol)").noLeakCheck().returns("""
                        v
                        1
                        2
                        """);
                assertQuery("SELECT v FROM " + table + " WHERE ts IN (NULL, '2024-01;1d', '2024-03-01') OR ts = '2024-03-10'").noLeakCheck().returns("""
                        v
                        1
                        2
                        4
                        5
                        """);
            }
        });
    }

    @Test
    public void testRuntimeConstantInvalidTextFailsOnEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (t2 TIMESTAMP, tn TIMESTAMP_NS, d DATE, v INT)");
            for (String column : TEMPORAL_COLUMNS) {
                for (String textType : TEXT_TYPES) {
                    for (String predicate : TEXT_PREDICATES) {
                        // text compared with a TIMESTAMP or DATE column converts at the column's type and fails at the text
                        final String targetType = column.equals("d") ? "DATE" : column.equals("t2") ? "TIMESTAMP" : "TIMESTAMP_NS";
                        final String query = "SELECT v FROM t WHERE " + predicate.replace("?", column);
                        final ObjList<BindVarTuple> cases = new ObjList<>();
                        cases.add(BindVarTuple.ok("valid text", "v\n", texts(textType, "2024-01-02", null)));
                        cases.add(BindVarTuple.fails("invalid text", query.indexOf(":s"), "inconvertible value: `abc` [" + textType + " -> " + targetType + "]",
                                texts(textType, "abc", null)));
                        assertQuery(query).noLeakCheck().assertBinds(cases);
                    }
                }
            }
        });
    }

    @Test
    public void testRuntimeIntervalTextFailsAtItsPosition() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO xd VALUES ('2024-01-10', '2024-01-10', 1), ('2024-03-01', '2024-03-01', 2), (NULL, '2024-03-10', 3)");
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String table : TABLES) {
                        for (String key : new String[]{"ts", "t2"}) {
                            assertIntervalText(table, key + " IN ", "v\n1\n2\n", "v\n");
                            assertIntervalText(table, key + " NOT IN ", "v\n3\n4\n5\n", ALL);
                        }
                    }
                    assertIntervalText("xd", "d IN ", "v\n1\n", "v\n3\n");
                    assertIntervalText("xd", "d NOT IN ", "v\n2\n3\n", "v\n1\n2\n");
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextMatchesConstantText() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (t2 TIMESTAMP, tn TIMESTAMP_NS, d DATE, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T23:59:59.999999Z', '2024-01-01T23:59:59.999999999Z', '2024-01-01T23:59:59.999Z', 1),
                        ('2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', '2024-01-02T00:00:00.000Z', 2),
                        ('2024-01-02T00:00:00.000001Z', '2024-01-02T00:00:00.000000001Z', '2024-01-02T00:00:00.001Z', 3),
                        (NULL, NULL, NULL, 4)
                    """);
            final String atBoundary = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	true	true	false	false	false	true	false	true	false
                    2	false	true	false	true	true	false	false	true	true
                    3	false	false	true	true	false	true	true	false	true
                    4	false	false	false	false	false	true	false	false	false
                    """;
            final String belowAll = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	false	false	true	true	false	true	true	false	true
                    2	false	false	true	true	false	true	true	false	true
                    3	false	false	true	true	false	true	true	false	false
                    4	false	false	false	false	false	true	false	false	false
                    """;
            final String nullText = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	false	false	false	false	false	true	false	false	false
                    2	false	false	false	false	false	true	false	false	false
                    3	false	false	false	false	false	true	false	false	false
                    4	false	true	false	true	true	false	false	true	false
                    """;
            for (String column : TEMPORAL_COLUMNS) {
                final String query = TEXT_COMPARISONS.replace("?", column);
                assertQuery(query.replace(":s", "'2024-01-02'").replace(":e", "'2024-01-03'"))
                        .noLeakCheck()
                        .expectSize()
                        .returns(atBoundary);
                final boolean isDate = column.equals("d");
                final String targetType = isDate ? "DATE" : column.equals("t2") ? "TIMESTAMP" : "TIMESTAMP_NS";
                for (String textType : TEXT_TYPES) {
                    final ObjList<BindVarTuple> cases = new ObjList<>();
                    cases.add(BindVarTuple.ok("text at boundary", atBoundary, texts(textType, "2024-01-02", "2024-01-03")));
                    cases.add(BindVarTuple.ok("text rebound below all rows", belowAll, texts(textType, "2024-01-01", "2024-01-02")));
                    cases.add(BindVarTuple.ok("null text", nullText, texts(textType, null, "2024-01-03")));
                    cases.add(BindVarTuple.fails("invalid text", query.indexOf(":s"), "inconvertible value: `abc` [" + textType + " -> " + targetType + "]",
                            texts(textType, "abc", "2024-01-03")));
                    assertQuery(query).noLeakCheck().expectSize().assertBinds(cases);
                }
            }
        });
    }

    @Test
    public void testRuntimeConstantSubPrecisionTextMatchesConstantText() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (t2 TIMESTAMP, tn TIMESTAMP_NS, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', 1),
                        ('2024-01-02T00:00:00.000001Z', '2024-01-02T00:00:00.000001000Z', 2),
                        (NULL, NULL, 3)
                    """);
            final String betweenRows = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	true	true	false	false	false	true	false	true	false
                    2	false	false	true	true	false	true	true	false	true
                    3	false	false	false	false	false	true	false	false	false
                    """;
            final String atSecondRow = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	true	true	false	false	false	true	false	true	false
                    2	false	true	false	true	true	false	false	true	true
                    3	false	false	false	false	false	true	false	false	false
                    """;
            final String inside = "2024-01-02T00:00:00.0000005Z";
            final String insideEnd = "2024-01-02T00:00:00.0000015Z";
            for (String column : new String[]{"t2", "tn"}) {
                final String query = TEXT_COMPARISONS.replace("?", column);
                assertQuery(query.replace(":s", "'" + inside + "'").replace(":e", "'" + insideEnd + "'"))
                        .noLeakCheck()
                        .expectSize()
                        .returns(betweenRows);
                for (String textType : TEXT_TYPES) {
                    final ObjList<BindVarTuple> cases = new ObjList<>();
                    cases.add(BindVarTuple.ok("text between rows", betweenRows, texts(textType, inside, insideEnd)));
                    cases.add(BindVarTuple.ok("text rebound at a row", atSecondRow, texts(textType, "2024-01-02T00:00:00.000001Z", "2024-01-03")));
                    cases.add(BindVarTuple.ok("text rebound between rows", betweenRows, texts(textType, inside, insideEnd)));
                    assertQuery(query).noLeakCheck().expectSize().assertBinds(cases);
                }
            }
        });
    }

    @Test
    public void testRuntimeConstantSubMillisecondTextMatchesConstantTextOverDate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, d DATE, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01', '2024-01-02T00:00:00.000Z', 1),
                        ('2024-01-02', '2024-01-02T00:00:00.001Z', 2),
                        ('2024-01-03', NULL, 3)
                    """);
            final String betweenRows = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	true	true	false	false	false	true	false	true	false
                    2	false	false	true	true	false	true	true	false	true
                    3	false	false	false	false	false	true	false	false	false
                    """;
            final String atSecondRow = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	true	true	false	false	false	true	false	true	false
                    2	false	true	false	true	true	false	false	true	true
                    3	false	false	false	false	false	true	false	false	false
                    """;
            final String query = TEXT_COMPARISONS.replace("?", "d");
            final String filtered = "SELECT v FROM t WHERE #";
            // half a millisecond after the first row and before the second, at each precision text spells
            final String[][] texts = {
                    {"2024-01-02T00:00:00.0005Z", "2024-01-02T00:00:00.0015Z"},
                    {"2024-01-02T00:00:00.000500Z", "2024-01-02T00:00:00.001500Z"},
                    {"2024-01-02T00:00:00.000500001Z", "2024-01-02T00:00:00.001499999Z"}
            };
            final String[][] filters = {
                    {"d < :s", "v\n1\n"}, {"d <= :s", "v\n1\n"}, {"d > :s", "v\n2\n"}, {"d >= :s", "v\n2\n"},
                    {"d = :s", "v\n"}, {"d != :s", "v\n1\n2\n3\n"}, {":s < d", "v\n2\n"}, {"NOT (d < :s)", "v\n2\n3\n"},
                    {"d BETWEEN :s AND :e", "v\n2\n"}, {"d BETWEEN :e AND :s", "v\n2\n"}, {"d NOT BETWEEN :s AND :e", "v\n1\n3\n"},
                    {"d IN (:s, :e)", "v\n"}
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int partitions = 0; partitions < 2; partitions++) {
                    if (partitions == 1) {
                        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                    }
                    for (String[] text : texts) {
                        assertQuery(query.replace(":s", "'" + text[0] + "'").replace(":e", "'" + text[1] + "'"))
                                .noLeakCheck()
                                .expectSize()
                                .returns(betweenRows);
                        for (String[] filter : filters) {
                            assertQuery(filtered.replace("#", filter[0]).replace(":s", "'" + text[0] + "'").replace(":e", "'" + text[1] + "'"))
                                    .noLeakCheck()
                                    .sizeMayVary()
                                    .returns(filter[1]);
                        }
                        for (String textType : TEXT_TYPES) {
                            final ObjList<BindVarTuple> cases = new ObjList<>();
                            cases.add(BindVarTuple.ok("text between rows", betweenRows, texts(textType, text[0], text[1])));
                            cases.add(BindVarTuple.ok("text rebound at a row", atSecondRow, texts(textType, "2024-01-02T00:00:00.001Z", "2024-01-03")));
                            cases.add(BindVarTuple.ok("text rebound between rows", betweenRows, texts(textType, text[0], text[1])));
                            assertQuery(query).noLeakCheck().expectSize().assertBinds(cases);
                            for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                                sqlExecutionContext.setJitMode(jit);
                                for (String[] filter : filters) {
                                    final ObjList<BindVarTuple> filterCases = new ObjList<>();
                                    filterCases.add(BindVarTuple.ok("text between rows", filter[1], texts(textType, text[0], text[1])));
                                    assertQuery(filtered.replace("#", filter[0])).noLeakCheck().sizeMayVary().assertBinds(filterCases);
                                }
                            }
                            sqlExecutionContext.setJitMode(jitMode);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testRuntimeConstantSubMillisecondTextOverDateLiftedIntoJoinCondition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, v INT)");
            execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000Z', 1), ('2024-01-02T00:00:00.001Z', 2), (NULL, 3)");
            final String[][] conditions = {
                    {"t.d < y.s", "v\tc\n1\t1\n2\tnull\n3\tnull\n"},
                    {"t.d >= y.s", "v\tc\n1\tnull\n2\t1\n3\tnull\n"},
                    {"t.d != y.s", "v\tc\n1\t1\n2\t1\n3\t1\n"}
            };
            for (String[] condition : conditions) {
                final String query = "SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT :s s, count() c FROM t t2 WHERE t2.v = t.v) y ON "
                        + condition[0] + " ORDER BY t.v";
                for (String textType : TEXT_TYPES) {
                    final ObjList<BindVarTuple> cases = new ObjList<>();
                    cases.add(BindVarTuple.ok("half a millisecond", condition[1],
                            bindVariableService -> bindText(bindVariableService, textType, "s", "2024-01-02T00:00:00.0005Z")));
                    cases.add(BindVarTuple.ok("half a millisecond in microseconds", condition[1],
                            bindVariableService -> bindText(bindVariableService, textType, "s", "2024-01-02T00:00:00.000500Z")));
                    assertQuery(query).noLeakCheck().assertBinds(cases);
                }
            }
        });
    }

    @Test
    public void testRuntimeConstantEqualsNoColumnTextBetweenItsValues() throws Exception {
        // text a column holds that spells an instant between two values of the operand equals neither, compared with a
        // runtime constant as with a column
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s STRING, ms STRING, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.0000005Z', '2024-01-01T00:00:00.0005Z', 1),
                        ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000Z', 2)
                    """);
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-01"));
            bindVariableService.setDate(1, MillisTimestampDriver.floor("2024-01-01"));
            final String[][] filters = {
                    {"$1 = s", "v\n2\n"}, {"s = $1", "v\n2\n"}, {"$1 != s", "v\n1\n"},
                    {"$2 = ms", "v\n2\n"}, {"ms = $2", "v\n2\n"}, {"ms != $2", "v\n1\n"}
            };
            for (String[] filter : filters) {
                assertQuery("SELECT v FROM t WHERE " + filter[0] + " ORDER BY v").noLeakCheck().returns(filter[1]);
            }
        });
    }

    @Test
    public void testRuntimeTextReadsAsLiteralInEveryForm() throws Exception {
        // Text a comparison compares with a DATE, TIMESTAMP or TIMESTAMP_NS reads by one rule whether it is a literal
        // or bound at runtime: bound text keeps the rows the literal keeps, and fails at the bound text where the
        // literal fails at the literal.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, v INT)");
            final String[] instants = {
                    "1969-12-31T23:59:59.999999999Z", "1970-01-01T00:00:02.023999999Z", "1970-01-01T00:00:02.024000000Z",
                    "2023-12-31T23:59:59.999999999Z", "2024-01-01T00:00:00.000000000Z", "2024-01-01T00:00:00.000000001Z",
                    "2024-01-01T00:00:00.001000000Z", "2024-01-02T00:00:00.000000000Z", "2024-01-02T09:11:12.123000000Z",
                    "2024-01-02T10:11:12.000000000Z", "2024-01-02T10:11:12.123000000Z", "2024-01-02T10:11:12.123456000Z",
                    "2024-01-02T10:11:12.123456789Z", "2024-02-29T00:00:00.000000000Z", "2024-03-01T00:00:00.000000000Z"
            };
            final StringBuilder insert = new StringBuilder("INSERT INTO t VALUES ");
            for (int i = 0; i < instants.length; i++) {
                final String instant = "'" + instants[i] + "'::TIMESTAMP_NS";
                insert.append(i == 0 ? "" : ", ").append('(').append(instant).append("::DATE, ").append(instant).append("::TIMESTAMP, ")
                        .append(instant).append(", ").append(i).append(')');
            }
            execute(insert + ", (NULL, NULL, NULL, 15)");
            final String[] accepted = {
                    null, "2024", "2024-01", "2024-01-02", "2024-01-02T10", "2024-01-02T10:11", "2024-01-02T10:11:12",
                    "2024-01-02T10:11:12.1", "2024-01-02T10:11:12.123", "2024-01-02T10:11:12.1234", "2024-01-02T10:11:12.123456",
                    "2024-01-02T10:11:12.1234567", "2024-01-02T10:11:12.123456789", "2024-01-02T00:00:00.0005Z",
                    "2024-01-02T10:11:12Z", "2024-01-02T10:11:12+01:00", "2024-01-02T10:11:12+01", "2024-01-02T10:11:12.123+01:00",
                    "2024-01-02T10:11:12.123456789-01:00", "2024-01-02 10:11:12", "2024-01-02 10:11:12Z", "2024-01-02 10:11:12+01",
                    "2024-W01", "2024-W01-2", "2024-02-29", "1969-12-31T23:59:59.999999Z", "1970-01-01T00:00:02.024",
                    "2262-04-11T23:47:16.854775807Z", "2262-04-11T23:47:16.854775808Z", "1677-09-21", "2263-01-01T00:00:00.000000001Z",
                    "9999-12-31T23:59:59.999999Z"
            };
            // the instants a TIMESTAMP_NS cannot hold
            final ObjList<String> beyondNanos = new ObjList<>("1677-09-21", "2263-01-01T00:00:00.000000001Z", "9999-12-31T23:59:59.999999Z");
            final String[] rejected = {
                    "", "abc", " 2024", "2024 ", "2024.5", "0", "-1", "123", "12345", "20240102", "1704844800000",
                    "1704844800000000", "1704844800000000000", "2024-1-2", "2024-01-02T25", "2023-02-29",
                    "2024-01-02T10:11:12.1234567891", "2024-01-02 UTC", "2024-01-02 Europe/London", "2024-01-02 10:11:12 UTC",
                    "2024-01-02 10:11:12.123 UTC"
            };
            // the texts no timestamp literal spells that every operand reads as an epoch number in its own unit or as a
            // PostgreSQL date with a zone name, as its implicit conversion does
            final ObjList<String> implicitForms = new ObjList<>(
                    "0", "-1", "123", "12345", "20240102", "1704844800000", "1704844800000000", "1704844800000000000",
                    "2024-01-02 UTC", "2024-01-02 Europe/London"
            );
            final String[] predicates = {
                    "# = :s", "# != :s", "# < :s", "# <= :s", "# > :s", "# >= :s", ":s < #", ":s >= #",
                    "# BETWEEN :s AND '2030'", "# BETWEEN '2030' AND :s", "# BETWEEN '1960' AND :s", "# NOT BETWEEN :s AND '2030'"
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String column : TEMPORAL_COLUMNS) {
                        for (String predicate : predicates) {
                            final String sql = "SELECT v FROM t WHERE " + predicate.replace("#", column);
                            for (String text : accepted) {
                                if (column.equals("tn") && beyondNanos.contains(text)) {
                                    assertLiteralAndRuntimeTextFail(sql, column, text, "[TIMESTAMP -> TIMESTAMP_NS]");
                                } else {
                                    assertRuntimeTextReadsAsLiteral(sql, text);
                                }
                            }
                            for (String text : rejected) {
                                if (implicitForms.contains(text)) {
                                    assertRuntimeTextReadsAsLiteral(sql, text);
                                } else {
                                    assertLiteralAndRuntimeTextFail(sql, column, text, literalTextError(column, predicate, text));
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testRuntimeDateTextSpellsYearNotEpoch() throws Exception {
        // Four digits spell a year, as the literal reads them, rather than as many epoch milliseconds.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('1970-01-01T00:00:02.023Z', 1),
                        ('1970-01-01T00:00:02.024Z', 2),
                        ('2023-12-31T23:59:59.999Z', 3),
                        ('2024-01-01T00:00:00.000Z', 4),
                        ('2024-12-31T23:59:59.999Z', 5),
                        (NULL, 6)
                    """);
            final String[][] filters = {
                    {"d = :s", "v\n4\n"}, {"d != :s", "v\n1\n2\n3\n5\n6\n"}, {"d < :s", "v\n1\n2\n3\n"}, {"d <= :s", "v\n1\n2\n3\n4\n"},
                    {"d > :s", "v\n5\n"}, {"d >= :s", "v\n4\n5\n"}, {"d BETWEEN :s AND '2025'", "v\n4\n5\n"},
                    {"d BETWEEN '2025' AND :s", "v\n4\n5\n"}, {"d < concat(:s, '')", "v\n1\n2\n3\n"}
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String[] filter : filters) {
                        final String sql = "SELECT v FROM t WHERE " + filter[0];
                        assertQuery(sql.replace(":s", "'2024'")).noLeakCheck().sizeMayVary().returns(filter[1]);
                        for (String textType : TEXT_TYPES) {
                            final ObjList<BindVarTuple> cases = new ObjList<>();
                            cases.add(BindVarTuple.ok("year", filter[1], texts(textType, "2024", null)));
                            assertQuery(sql).noLeakCheck().sizeMayVary().assertBinds(cases);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testDateTextReadsEpochAndZoneFormsAfterTimestampLiteral() throws Exception {
        // Text compared with a DATE that spells no timestamp literal reads as DATE text always has: as an epoch number of
        // milliseconds, or as a PostgreSQL date with a zone name. The literal and the text bound as STRING or VARCHAR
        // keep the rows a model of the comparison keeps, and fail alike for text that spells no DATE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, v INT)");
            final String[] rows = {
                    "1969-12-31T23:59:59.999Z", "1970-01-01T00:00:00.000Z", "1970-01-01T00:00:02.024Z", "2024-01-01T00:00:00.000Z",
                    "2024-01-01T23:00:00.000Z", "2024-01-02T00:00:00.000Z", "2024-01-02T10:11:12.123Z", "2024-01-10T00:00:00.000Z", null
            };
            final long[] values = new long[rows.length];
            final StringBuilder insert = new StringBuilder("INSERT INTO t VALUES ");
            for (int i = 0; i < rows.length; i++) {
                values[i] = rows[i] == null ? Numbers.LONG_NULL : Instant.parse(rows[i]).toEpochMilli();
                insert.append(i == 0 ? "" : ", ").append('(').append(rows[i] == null ? "NULL" : "'" + rows[i] + "'").append(", ").append(i).append(')');
            }
            execute(insert.toString());
            final long epoch = 1_704_844_800_000L;
            final String[] texts = {
                    "1704844800000", "1_704_844_800_000", "1704844800000L", "0", "-1", "2024", "2024-01-02 UTC", "2024-01-02 Europe/Berlin",
                    "2024-01-02 10:11:12UTC", "2024-01-02 10:11:12.123UTC", "2024-W01", "2024-W01-2", "9223372036854775807",
                    "-9223372036854775807", "-9223372036854775808", null
            };
            final long[] instants = {
                    epoch, epoch, epoch, 0, -1, Instant.parse("2024-01-01T00:00:00Z").toEpochMilli(), Instant.parse("2024-01-02T00:00:00Z").toEpochMilli(),
                    ZonedDateTime.of(2024, 1, 2, 0, 0, 0, 0, ZoneId.of("Europe/Berlin")).toInstant().toEpochMilli(),
                    Instant.parse("2024-01-02T10:11:12Z").toEpochMilli(), Instant.parse("2024-01-02T10:11:12.123Z").toEpochMilli(),
                    Instant.parse("2024-01-01T00:00:00Z").toEpochMilli(), Instant.parse("2024-01-02T00:00:00Z").toEpochMilli(),
                    Long.MAX_VALUE, Long.MIN_VALUE + 1, Numbers.LONG_NULL, Numbers.LONG_NULL
            };
            final String[] rejected = {
                    "9223372036854775808", "-9223372036854775809", "1704844800000_", "2024.5", "2024-01-02 Mars/Olympus",
                    "2024-01-02 10:11:12 UTC"
            };
            final String[] predicates = {
                    "d = :s", "d != :s", "d < :s", "d <= :s", "d > :s", "d >= :s", ":s < d", ":s >= d",
                    "d BETWEEN :s AND '2024-01-05'", "d BETWEEN '2024-01-05' AND :s"
            };
            final long bound = Instant.parse("2024-01-05T00:00:00Z").toEpochMilli();
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String predicate : predicates) {
                        final String sql = "SELECT v FROM t WHERE " + predicate;
                        final int position = sql.indexOf(":s");
                        final String[] expected = new String[texts.length];
                        for (int i = 0; i < texts.length; i++) {
                            if (predicate.contains("BETWEEN") && isBeyondTimestamp(instants[i])) {
                                continue;
                            }
                            final StringBuilder kept = new StringBuilder("v\n");
                            for (int row = 0; row < values.length; row++) {
                                if (isKeptByDateComparison(predicate, values[row], instants[i], bound)) {
                                    kept.append(row).append('\n');
                                }
                            }
                            expected[i] = kept.toString();
                            assertQuery(sql.replace(":s", texts[i] == null ? "NULL" : "'" + texts[i] + "'"))
                                    .noLeakCheck()
                                    .sizeMayVary()
                                    .returns(expected[i]);
                        }
                        for (String text : rejected) {
                            assertQuery(sql.replace(":s", "'" + text + "'")).noLeakCheck().fails(position, "Invalid date [str=" + text + "]");
                        }
                        for (String textType : TEXT_TYPES) {
                            final ObjList<BindVarTuple> cases = new ObjList<>();
                            for (int i = 0; i < texts.length; i++) {
                                if (expected[i] != null) {
                                    cases.add(BindVarTuple.ok(String.valueOf(texts[i]), expected[i], texts(textType, texts[i], null)));
                                }
                            }
                            for (String text : rejected) {
                                cases.add(BindVarTuple.fails(text, position, "inconvertible value: `" + text + "` [" + textType + " -> DATE]",
                                        texts(textType, text, null)));
                            }
                            assertQuery(sql).noLeakCheck().sizeMayVary().assertBinds(cases);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testTemporalConstantsInListsAndBounds() throws Exception {
        // NULL bounds match no row, an IN element of the column's type and NULL text read as themselves, text an IN
        // element spells at a finer precision than the column matches no row, and a single constant BETWEEN bound
        // reaches the column's precision only when it is exact there.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (t2 TIMESTAMP, v INT)");
            execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000001Z', 2), (NULL, 3)");
            final String[][] filters = {
                    {"t2 BETWEEN NULL::TIMESTAMP_NS AND '2024-01-03'", "v\n"},
                    {"t2 BETWEEN '2024-01-01' AND NULL::TIMESTAMP_NS", "v\n"},
                    {"t2 IN ('2024-01-02T00:00:00.000001Z'::TIMESTAMP, '2024-01-03'::TIMESTAMP)", "v\n2\n"},
                    {"t2 IN ('2024-01-02T00:00:00'::SYMBOL, '2024-01-03', NULL::SYMBOL)", "v\n1\n3\n"},
                    {"t2 IN (NULL::VARCHAR, '2024-01-02T00:00:00.000001Z', '2024-01-03')", "v\n2\n3\n"},
                    {"t2 IN ('2024-01-02T00:00:00.0000005Z', :s)", "v\n2\n"},
                    {"t2 BETWEEN '2024-01-02T00:00:00.0000005Z' AND :e", "v\n2\n"},
                    {"t2 BETWEEN '2024-01-02T00:00:00.000001Z'::TIMESTAMP_NS AND :e", "v\n2\n"},
                    {"t2 BETWEEN NULL::TIMESTAMP_NS AND :e", "v\n"}
            };
            for (String[] filter : filters) {
                for (String textType : TEXT_TYPES) {
                    final ObjList<BindVarTuple> cases = new ObjList<>();
                    cases.add(BindVarTuple.ok(filter[0], filter[1], texts(textType, "2024-01-02T00:00:00.000001Z", "2024-01-03")));
                    assertQuery("SELECT v FROM t WHERE " + filter[0]).noLeakCheck().sizeMayVary().assertBinds(cases);
                }
            }
        });
    }

    @Test
    public void testDateTextLiteralSpellsIsoWeek() throws Exception {
        // A DATE reads an ISO week as a TIMESTAMP does: 2024-W01 is the week from Monday 2024-01-01, -2 its Tuesday.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, v INT)");
            execute("INSERT INTO t VALUES ('2023-12-31T23:59:59.999Z', 1), ('2024-01-01', 2), ('2024-01-02', 3), ('2024-01-08', 4)");
            final String[][] filters = {
                    {"d = '2024-W01'", "v\n2\n"}, {"d >= '2024-W01'", "v\n2\n3\n4\n"}, {"d < '2024-W01'", "v\n1\n"},
                    {"d = '2024-W01-2'", "v\n3\n"}, {"d BETWEEN '2024-W01' AND '2024-W01-2'", "v\n2\n3\n"},
                    {"d IN ('2024-W01', '2024-W02')", "v\n2\n4\n"}, {"to_str('2024-W01-2', 'yyyy-MM-dd') = '2024-01-02'", "v\n1\n2\n3\n4\n"}
            };
            for (String[] filter : filters) {
                assertQuery("SELECT v FROM t WHERE " + filter[0]).noLeakCheck().sizeMayVary().returns(filter[1]);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextBoundsMatchLiteralsOverDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // point unions, IN lists, BETWEEN in either order, and monotonic calls of the timestamp, which interval
            // extraction reads the converted text of
            final String[] predicates = {
                    "ts = :s OR ts = :e", "ts = :s OR ts = :e OR ts = '2024-02-09'", "NOT (ts = :s OR ts = :e)",
                    "ts IN (:s, :e)", "ts NOT IN (:s, :e)", "ts > :s AND ts < :e", "ts >= :s AND ts <= :e",
                    "ts BETWEEN :s AND :e", "ts BETWEEN :e AND :s", "ts NOT BETWEEN :s AND :e",
                    "dateadd('d', 1, ts) > :s", "dateadd('d', 1, ts) >= :s", "dateadd('d', 1, ts) < :e",
                    "dateadd('d', 1, ts) <= :e", "dateadd('d', 1, ts) = :s", ":s < dateadd('d', 1, ts)",
                    "dateadd('d', 1, ts) BETWEEN :s AND :e", "dateadd('d', 1, ts) BETWEEN :e AND :s"
            };
            // rows spelled in full and short, the rows a day later, text finer than the timestamp, bounds in reverse
            // order and NULL text
            final String[][] texts = {
                    {"2024-01-31T23:00:00.000000Z", "2024-03-01T00:00:00.000000Z"},
                    {"2024-01-31T23", "2024-03-01"},
                    {"2024-02-01T23", "2024-03-02"},
                    {"2024-01-31T23:00:00.0000005Z", "2024-03-01T00:00:00.000000001Z"},
                    {"2024-02-01T23:00:00.000000001Z", "2024-03-01T23:59:59.9999999Z"},
                    {"2024-03-01", "2024-01-31T23"},
                    {null, "2024-03-01"}
            };
            for (String table : TABLES) {
                for (String predicate : predicates) {
                    for (String[] text : texts) {
                        assertRuntimeTextMatchesLiteral(table, predicate, text[0], text[1]);
                    }
                    if (!predicate.contains(" IN ")) {
                        final String sql = "SELECT v FROM " + table + " WHERE " + predicate;
                        final String targetType = table.equals("x") ? "TIMESTAMP" : "TIMESTAMP_NS";
                        printSql(sql.replace(":s", "'2024-02-09'").replace(":e", "'2024-03-10'"));
                        final String valid = sink.toString();
                        for (String textType : TEXT_TYPES) {
                            final ObjList<BindVarTuple> cases = new ObjList<>();
                            cases.add(BindVarTuple.ok("valid text", valid, texts(textType, "2024-02-09", "2024-03-10")));
                            final boolean isStartRead = sql.contains(":s");
                            cases.add(BindVarTuple.fails("invalid text", sql.indexOf(isStartRead ? ":s" : ":e"),
                                    "inconvertible value: `abc` [" + textType + " -> " + targetType + "]",
                                    texts(textType, isStartRead ? "abc" : "2024-03-01", isStartRead ? "2024-03-01" : "abc")));
                            cases.add(BindVarTuple.ok("valid text rebound", valid, texts(textType, "2024-02-09", "2024-03-10")));
                            assertQuery(sql).noLeakCheck().sizeMayVary().assertBinds(cases);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testRuntimeConstantTextCaseKeyComparedWithTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = "SELECT v, CASE :s WHEN '2024-03-01'::timestamp THEN 'march' WHEN '2024-01-31T23:00:00.000000Z'::timestamp THEN 'hour' ELSE 'miss' END k FROM x";
            for (String textType : TEXT_TYPES) {
                final ObjList<BindVarTuple> cases = new ObjList<>();
                cases.add(BindVarTuple.ok("hour", """
                        v	k
                        1	hour
                        2	hour
                        3	hour
                        4	hour
                        5	hour
                        """, bindVariableService -> bindText(bindVariableService, textType, "s", "2024-01-31T23")));
                cases.add(BindVarTuple.ok("text rebound", """
                        v	k
                        1	march
                        2	march
                        3	march
                        4	march
                        5	march
                        """, bindVariableService -> bindText(bindVariableService, textType, "s", "2024-03-01")));
                cases.add(BindVarTuple.ok("text matching no WHEN", """
                        v	k
                        1	miss
                        2	miss
                        3	miss
                        4	miss
                        5	miss
                        """, bindVariableService -> bindText(bindVariableService, textType, "s", "2024-03-01T00:00:00.000001Z")));
                assertQuery(query).noLeakCheck().expectSize().assertBinds(cases);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextFilterReachesJoinedTable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = "SELECT x.v, x2.v v2 FROM x JOIN x x2 ON x.t2 = x2.t2 WHERE x.t2 = :s";
            for (String textType : TEXT_TYPES) {
                bindVariableService.clear();
                bindText(bindVariableService, textType, "s", "2024-01-31T23");
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlan(selected("""
                                Hash Join Light
                                  condition: x2.t2=x.t2
                                    Async Filter workers: 1
                                      filter: :s::#=t2
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                                    Hash
                                        Async Filter workers: 1
                                          filter: :s::#=t2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                                """.replace("#", textType.toLowerCase())))
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Projection       |       |       1 |
                                |* 1 | └─Hash Join      |       |       1 |
                                |* 2 |   ├─Table Scan   | x     |       1 |
                                |  3 |   └─Hash Build   |       |       1 |
                                |* 4 |     └─Table Scan | x     |       1 |
                                -------------------------------------------
                                
                                  0 - columns: [x.v, x2.v AS v2]
                                  1 - condition: x.t2 = x2.t2
                                  2 - filter: x.t2 = timestamp_text_exact(:s, TIMESTAMP)
                                  4 - filter: x2.t2 = timestamp_text_exact(:s, TIMESTAMP)
                                """)
                        .returns("""
                                v	v2
                                2	2
                                """);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextLiftedIntoJoinCondition() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = """
                    SELECT x.v, y.s, y.c
                    FROM x LEFT JOIN LATERAL (SELECT :s s, count() c FROM x x2 WHERE x2.v = x.v) y ON x.t2 > y.s
                    ORDER BY x.v
                    """;
            for (String textType : TEXT_TYPES) {
                final ObjList<BindVarTuple> cases = new ObjList<>();
                cases.add(BindVarTuple.ok("hour", """
                        v	s	c
                        1		null
                        2		null
                        3	2024-01-31T23	1
                        4	2024-01-31T23	1
                        5	2024-01-31T23	1
                        """, bindVariableService -> bindText(bindVariableService, textType, "s", "2024-01-31T23")));
                cases.add(BindVarTuple.ok("text rebound", """
                        v	s	c
                        1		null
                        2		null
                        3		null
                        4		null
                        5	2024-03-01	1
                        """, bindVariableService -> bindText(bindVariableService, textType, "s", "2024-03-01")));
                cases.add(BindVarTuple.fails("invalid text", query.lastIndexOf("y.s"), "inconvertible value: `abc` [" + textType + " -> TIMESTAMP]",
                        bindVariableService -> bindText(bindVariableService, textType, "s", "abc")));
                assertQuery(query).noLeakCheck().assertBinds(cases);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextKeepsPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String textType : TEXT_TYPES) {
                final String type = textType.toLowerCase();
                bindVariableService.clear();
                bindText(bindVariableService, textType, "s", "2024-01-31T23");
                bindText(bindVariableService, textType, "e", "2024-03-01");
                assertQuery("SELECT v FROM x WHERE t2 > :s")
                        .noLeakCheck()
                        .withPlan(selected("""
                                Async Filter workers: 1
                                  filter: :s::#<t2
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                                """.replace("#", type)))
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |* 1 | └─Table Scan | x     |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [v]
                                  1 - filter: t2 > timestamp_text_floor(:s, TIMESTAMP)
                                """)
                        .returns("v\n3\n4\n5\n");
                assertQuery("SELECT v FROM x WHERE ts > :s")
                        .noLeakCheck()
                        .withPlan(selected("""
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: x
                                      intervals: [("2024-01-31T23:00:00.000001Z","MAX")]
                                """))
                        .withBatchPlan("""
                                ------------------------------------------
                                | Id | Operation       | Table | Workers |
                                ------------------------------------------
                                |  0 | Projection      |       |       1 |
                                |* 1 | └─Interval Scan | x     |       1 |
                                ------------------------------------------
                                
                                  0 - columns: [v]
                                  1 - intervals: ts > timestamp_text_floor(:s, TIMESTAMP)
                                """)
                        .returns("v\n3\n4\n5\n");
                assertQuery("SELECT v FROM x WHERE ts BETWEEN :s AND :e")
                        .noLeakCheck()
                        .withPlan(selected("""
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: x
                                      intervals: [("2024-01-31T23:00:00.000000Z","2024-03-01T00:00:00.000000Z")]
                                """))
                        .withBatchPlan("""
                                ------------------------------------------
                                | Id | Operation       | Table | Workers |
                                ------------------------------------------
                                |  0 | Projection      |       |       1 |
                                |* 1 | └─Interval Scan | x     |       1 |
                                ------------------------------------------
                                
                                  0 - columns: [v]
                                  1 - intervals: ts BETWEEN timestamp_text_symmetric(:s, TIMESTAMP) AND timestamp_text_symmetric(:e, TIMESTAMP)
                                """)
                        .returns("v\n2\n3\n4\n");
                // text converted at the timestamp's precision is a point the scan unions, which it reads exactly
                assertQuery("SELECT v FROM x WHERE ts = :s OR ts = :e")
                        .noLeakCheck()
                        .withPlan(selected("""
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: x
                                      intervals: [("2024-01-31T23:00:00.000000Z","2024-01-31T23:00:00.000000Z"),("2024-03-01T00:00:00.000000Z","2024-03-01T00:00:00.000000Z")]
                                """))
                        .withBatchPlan("""
                                ------------------------------------------
                                | Id | Operation       | Table | Workers |
                                ------------------------------------------
                                |  0 | Projection      |       |       1 |
                                |* 1 | └─Interval Scan | x     |       1 |
                                ------------------------------------------
                                
                                  0 - columns: [v]
                                  1 - intervals: (ts = timestamp_text_exact(:s, TIMESTAMP) OR ts = timestamp_text_exact(:e, TIMESTAMP))
                                """)
                        .returns("v\n2\n4\n");
                // the converted text bounds the day the call adds, which the scan inverts onto the timestamp
                assertQuery("SELECT v FROM x WHERE dateadd('d', 1, ts) > :s")
                        .noLeakCheck()
                        .withPlan(selected("""
                                Async Filter workers: 1
                                  filter: :s::#<dateadd('d',1,ts)
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: x
                                          intervals: [("2024-01-30T23:00:00.000001Z","294247-01-09T04:00:54.775807Z")]
                                """.replace("#", type)))
                        .withBatchPlan("""
                                ------------------------------------------
                                | Id | Operation       | Table | Workers |
                                ------------------------------------------
                                |  0 | Projection      |       |       1 |
                                |* 1 | └─Interval Scan | x     |       1 |
                                ------------------------------------------
                                
                                  0 - columns: [v]
                                  1 - intervals: dateadd('d', 1, ts) > timestamp_text_floor(:s, TIMESTAMP)
                                      filter: dateadd('d', 1, ts) > timestamp_text_floor(:s, TIMESTAMP)
                                """)
                        .returns("v\n2\n3\n4\n5\n");
                assertQuery("SELECT v FROM x WHERE ts > :s AND t2 < :e")
                        .noLeakCheck()
                        .withPlan(selected("""
                                Async Filter workers: 1
                                  filter: t2<:e::#
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: x
                                          intervals: [("2024-01-31T23:00:00.000001Z","MAX")]
                                """.replace("#", type)))
                        .withBatchPlan("""
                                ------------------------------------------
                                | Id | Operation       | Table | Workers |
                                ------------------------------------------
                                |  0 | Projection      |       |       1 |
                                |* 1 | └─Interval Scan | x     |       1 |
                                ------------------------------------------
                                
                                  0 - columns: [v]
                                  1 - intervals: ts > timestamp_text_floor(:s, TIMESTAMP)
                                      filter: t2 < timestamp_text_ceil(:e, TIMESTAMP)
                                """)
                        .returns("v\n3\n");
                assertQuery("SELECT dateadd('d', 1, :s) d FROM x LIMIT 1")
                        .noLeakCheck()
                        .withPlan("""
                                Limit value: 1 skip-rows: 0 take-rows: 1
                                    VirtualRecord
                                      functions: [dateadd('d',1,:s::#)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                                """.replace("#", type))
                        .withBatchPlan("""
                                -----------------------------------------
                                | Id | Operation      | Table | Workers |
                                -----------------------------------------
                                |  0 | Limit          |       |       1 |
                                |  1 | └─Projection   |       |       1 |
                                |  2 |   └─Table Scan | x     |       1 |
                                -----------------------------------------
                                
                                  0 - limit: 1
                                  1 - columns: [dateadd('d', 1, timestamp_text(:s, TIMESTAMP_NS)) AS d]
                                """)
                        .expectSize()
                        .returns("d\n2024-02-01T23:00:00.000000000Z\n");
                final String sampled = "SELECT ts, count() c FROM x SAMPLE BY 1d FROM :s TO :e";
                assertQuery(sampled)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .withPlan("""
                                Sample By
                                  fill: none
                                  range: (:s::#,:e::#)
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: x
                                          intervals: [("2024-01-31T23:00:00.000000Z","2024-02-29T23:59:59.999999Z")]
                                """.replace("#", type))
                        .withBatchPlan("""
                                ------------------------------------------
                                | Id | Operation       | Table | Workers |
                                ------------------------------------------
                                |  0 | Sample By       |       |       1 |
                                |* 1 | └─Interval Scan | x     |       1 |
                                ------------------------------------------
                                
                                  0 - stride: 1d
                                      keys: [ts]
                                      values: [count() AS c]
                                      align: calendar
                                      offset: '00:00'
                                      range: [:s, :e)
                                  1 - intervals: ts >= timestamp_text_ceil(:s, TIMESTAMP) AND ts < timestamp_text_ceil(:e, TIMESTAMP)
                                
                                Note
                                  - output ordered by ts
                                """)
                        .returns("""
                                ts	c
                                2024-01-31T23:00:00.000000Z	1
                                2024-02-08T23:00:00.000000Z	1
                                """);
                assertQuery("SELECT ts, count() c FROM x SAMPLE BY 1d FROM '2024-01-31T23' TO '2024-03-01'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts	c
                                2024-01-31T23:00:00.000000Z	1
                                2024-02-08T23:00:00.000000Z	1
                                """);
                assertQuery("SELECT v FROM x WHERE t2 > (SELECT :s)")
                        .noLeakCheck()
                        .returns("v\n3\n4\n5\n");
                assertQuery("SELECT dateadd('d', 1, k) d FROM (SELECT :s k, count() FROM x GROUP BY k)")
                        .noLeakCheck()
                        .expectSize()
                        .returns("d\n2024-02-01T23:00:00.000000000Z\n");
            }
            for (String table : TABLES) {
                final String targetType = table.equals("x") ? "TIMESTAMP" : "TIMESTAMP_NS";
                final String compared = "SELECT v FROM " + table + " WHERE t2 > current_user()";
                assertQuery(compared).noLeakCheck().fails(compared.indexOf("current_user"), "inconvertible value: `admin` [STRING -> " + targetType + "]");
            }
            final String shifted = "SELECT dateadd('d', 1, current_user()) FROM x";
            assertQuery(shifted).noLeakCheck().fails(shifted.indexOf("current_user"), "inconvertible value: `admin` [STRING -> TIMESTAMP_NS]");
        });
    }

    private static void bindText(BindVariableService bindVariableService, String textType, String name, String value) throws SqlException {
        if (textType.equals("STRING")) {
            bindVariableService.setStr(name, value);
        } else {
            bindVariableService.setVarchar(name, value != null ? new Utf8String(value) : null);
        }
    }

    private static String selected(String plan) {
        return "SelectedRecord\n" + plan.indent(4);
    }

    private static BindVariableTestSetter texts(String textType, String start, String end) {
        return bindVariableService -> {
            bindText(bindVariableService, textType, "s", start);
            if (end != null) {
                bindText(bindVariableService, textType, "e", end);
            }
        };
    }

    /**
     * Interval text that only execution knows, a function's value or a bind variable, searches the intervals it spells,
     * NULL text searches NULL, and text that spells no interval fails at the text whether the scan or the filter reads
     * it.
     */
    private void assertIntervalText(String table, String predicate, String inJanuary, String nullText) throws Exception {
        final String function = "SELECT v FROM " + table + " WHERE " + predicate + "current_user()";
        assertQuery(function).noLeakCheck().fails(function.indexOf("current_user"), "Invalid date: admin");
        final String limited = "SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE " + predicate + "current_user()";
        assertQuery(limited).noLeakCheck().fails(limited.indexOf("current_user"), "Invalid date: admin");
        final String bound = "SELECT v FROM " + table + " WHERE " + predicate + "$1";
        for (String textType : TEXT_TYPES) {
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("month", inJanuary, bindVariableService -> bindText(bindVariableService, textType, 0, "2024-01")));
            cases.add(BindVarTuple.ok("null text", nullText, bindVariableService -> bindText(bindVariableService, textType, 0, null)));
            cases.add(BindVarTuple.fails("invalid text", bound.indexOf("$1"), "Invalid date: abc",
                    bindVariableService -> bindText(bindVariableService, textType, 0, "abc")));
            cases.add(BindVarTuple.ok("month rebound", inJanuary, bindVariableService -> bindText(bindVariableService, textType, 0, "2024-01")));
            assertQuery(bound).noLeakCheck().assertBinds(cases);
        }
    }

    /**
     * The predicate over text bound to {@code :s} and {@code :e}, as STRING and as VARCHAR, keeps the rows the same
     * predicate keeps over the text written as literals, or over NULL for NULL text, whether interval extraction or a
     * filter above a LIMIT reads the text.
     */
    private void assertRuntimeTextMatchesLiteral(String table, String predicate, String start, String end) throws Exception {
        final String sql = "SELECT v FROM " + table + " WHERE " + predicate;
        final String literal = sql.replace(":s", start == null ? "NULL" : "'" + start + "'").replace(":e", "'" + end + "'");
        printSql(literal);
        final String expected = sink.toString();
        final String limited = "SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE " + predicate;
        for (String textType : TEXT_TYPES) {
            bindVariableService.clear();
            texts(textType, start, end).assignBindVariables(bindVariableService);
            assertQuery(sql).noLeakCheck().sizeMayVary().returns(expected);
            assertQuery(limited).noLeakCheck().sizeMayVary().returns(expected);
        }
    }

    /**
     * Whether a DATE of {@code millis} lies beyond the TIMESTAMP range, which BETWEEN compares a DATE in.
     */
    private static boolean isBeyondTimestamp(long millis) {
        return millis != Numbers.LONG_NULL && Math.abs(millis) > Long.MAX_VALUE / 1_000;
    }

    /**
     * Whether the DATE comparison {@code predicate} of the column with {@code :s} keeps a row holding {@code value}, both
     * in milliseconds: =, <= and >= match NULL with NULL, and no other comparison keeps a NULL.
     */
    private static boolean isKeptByDateComparison(String predicate, long value, long text, long bound) {
        final boolean isNull = value == Numbers.LONG_NULL || text == Numbers.LONG_NULL;
        return switch (predicate) {
            case "d = :s" -> value == text;
            case "d != :s" -> value != text;
            case "d < :s" -> !isNull && value < text;
            case "d <= :s", ":s >= d" -> value == text || !isNull && value < text;
            case "d > :s", ":s < d" -> !isNull && value > text;
            case "d >= :s" -> value == text || !isNull && value > text;
            default -> !isNull && Math.min(text, bound) <= value && value <= Math.max(text, bound);
        };
    }

    /**
     * The error of a comparison of the column with a text literal that spells no instant, as the binder reports it, see
     * {@code FunctionBinder.timestampTextError}.
     */
    private static String literalTextError(String column, String predicate, String text) {
        if (column.equals("d")) {
            return "Invalid date [str=" + text + "]";
        }
        if (predicate.contains("BETWEEN")) {
            return "Invalid date";
        }
        return predicate.contains("=") && !predicate.contains("<") && !predicate.contains(">")
                ? "invalid timestamp" : "Invalid date [str='" + text + "']";
    }

    /**
     * The text written as a literal in the query fails at the literal with {@code literalError}, and bound as STRING
     * or VARCHAR text fails at the bind variable, as text that spells no value of the column's type.
     */
    private void assertLiteralAndRuntimeTextFail(String sql, String column, String text, String literalError) throws Exception {
        final int position = sql.indexOf(":s");
        assertQuery(sql.replace(":s", "'" + text + "'")).noLeakCheck().fails(position, literalError);
        final String targetType = column.equals("d") ? "DATE" : column.equals("t2") ? "TIMESTAMP" : "TIMESTAMP_NS";
        for (String textType : TEXT_TYPES) {
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.fails(text, position, "inconvertible value: `" + text + "` [" + textType + " -> " + targetType + "]",
                    texts(textType, text, null)));
            // a list of failing cases types its bind variables from none of them
            bindVariableService.clear();
            texts(textType, text, null).assignBindVariables(bindVariableService);
            assertQuery(sql).noLeakCheck().sizeMayVary().assertBinds(cases);
        }
    }

    /**
     * The text bound as STRING or VARCHAR text keeps the rows the same text written as a literal keeps, or NULL for NULL
     * text.
     */
    private void assertRuntimeTextReadsAsLiteral(String sql, String text) throws Exception {
        printSql(sql.replace(":s", text == null ? "NULL" : "'" + text + "'"));
        final String expected = sink.toString();
        for (String textType : TEXT_TYPES) {
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok(String.valueOf(text), expected, texts(textType, text, null)));
            assertQuery(sql).noLeakCheck().sizeMayVary().assertBinds(cases);
        }
    }

    private static void bindText(BindVariableService bindVariableService, String textType, int index, String value) throws SqlException {
        if (textType.equals("STRING")) {
            bindVariableService.setStr(index, value);
        } else {
            bindVariableService.setVarchar(index, value != null ? new Utf8String(value) : null);
        }
    }

    private void assertError(String table, String predicate, int offset, String message) throws Exception {
        final String direct = "SELECT v FROM " + table + " WHERE " + predicate;
        assertQuery(direct).noLeakCheck().fails(direct.indexOf(predicate) + offset, message);
        final String limited = "SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE " + predicate;
        assertQuery(limited).noLeakCheck().fails(limited.indexOf(predicate) + offset, message);
        final String pruned = "SELECT v FROM (SELECT v, " + predicate + " b FROM " + table + ")";
        assertQuery(pruned).noLeakCheck().fails(pruned.indexOf(predicate) + offset, message);
        final String folded = direct + " OR true";
        assertQuery(folded).noLeakCheck().fails(folded.indexOf(predicate) + offset, message);
        final String view = "CREATE VIEW v AS (" + direct + ")";
        assertException(view, view.indexOf(predicate) + offset, message);
    }

    private static String atPrecision(String table, String intervals) {
        return table.equals("x") ? intervals : intervals
                .replace(".999999Z", ".999999999Z")
                .replace(".000000Z", ".000000000Z")
                .replace(".000001Z", ".000000001Z");
    }

    private void assertSameOnEveryPath(String table, String predicate, String expected, String intervals) throws Exception {
        assertSameEverywhere(table, predicate, expected, "intervals: " + atPrecision(table, intervals));
        assertQuery("SELECT v FROM " + table + " WHERE " + predicate.replaceAll("\\bts\\b", "t2")).noLeakCheck().returns(expected);
    }

    private void assertSameEverywhere(String table, String predicate, String expected, String intervals) throws Exception {
        final String direct = "SELECT v FROM " + table + " WHERE " + predicate;
        assertQuery(direct).noLeakCheck()
                .withPlanContaining("Interval forward scan on: " + table, intervals)
                .withBatchPlanContaining("Interval Scan", table, "intervals: ts in ")
                .returns(expected);
        assertQuery("SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE " + predicate).noLeakCheck().returns(expected);
        assertQuery("SELECT v FROM (SELECT v, " + predicate + " b FROM " + table + ")").noLeakCheck().expectSize().returns("""
                v
                1
                2
                3
                4
                5
                """);
        assertQuery(direct + " OR true").noLeakCheck().expectSize().returns("""
                v
                1
                2
                3
                4
                5
                """);
        execute("CREATE VIEW v AS (" + direct + ")");
        assertQuery("SELECT * FROM v").noLeakCheck().returns(expected);
        execute("DROP VIEW v");
    }

}
