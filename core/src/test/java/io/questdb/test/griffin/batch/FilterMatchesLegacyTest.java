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

import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import java.util.Objects;

/**
 * The filters and mixed-type arithmetic evaluated by the batch engine keep the exact expected rows and values:
 * comparisons of each type with each operator and with values around the edges of the type, lists of values, tests
 * for NULL, arithmetic, and conjunctions and disjunctions.
 */
public class FilterMatchesLegacyTest extends AbstractCairoTest {
    private static final int BIND_INT = 2;
    private static final long BIND_LONG = 3L;
    private static final double BIND_DOUBLE = 0.1;
    private static final long BIND_TS = 700L;
    private static final String BIND_STR = "b";
    private static final int IPV4_0_0_0_7 = 7;
    private static final int IPV4_200_0_0_7 = (200 << 24) | 7;
    private static final String[] OPERATORS = {"=", "<>", "<", "<=", ">", ">="};
    // the values that each column compares with, constants and, as the last one, a bind variable
    private static final String[][] COMPARISONS = {
            {"b", "0", "-128", "127", "1_000", "NULL", "$1"},
            {"s", "0", "-32_768", "32_767", "100_000", "NULL", "$1"},
            {"i", "0", "-2_147_483_647", "2_147_483_647", "NULL", "3_000_000_000", "$1"},
            {"l", "0", "-9_223_372_036_854_775_807", "9_223_372_036_854_775_807", "NULL", "$2"},
            {"f", "0", "0.5", "0.1", "1e30", "NULL", "$3"},
            {"d", "0", "0.5", "0.1", "0.10000000005", "1e300", "NULL", "$3"},
            {"ts", "'1970-01-01T00:00:00.000100'", "NULL", "$4"},
            {"dt", "'1970-01-01T00:00:00.100'", "NULL"},
            {"c", "'c'", "NULL"},
            {"ip", "'0.0.0.7'", "'200.0.0.7'", "NULL"},
            {"top", "0", "3", "NULL", "$1"},
            {"i", "l", "d", "f", "s", "b", "top"},
            {"l", "d", "f", "s", "b"},
            {"d", "f", "s"},
            {"f", "s", "b"}
    };
    private static final String[] PREDICATES = {
            "sym = 'a'", "sym <> 'a'", "sym = 'none'", "sym <> 'none'", "sym = NULL", "sym <> NULL", "sym = $5", "sym <> $5",
            "sym IN ('a', 'c')", "sym NOT IN ('a', 'c')", "sym IN ('a', 'none', NULL)",
            "i IN (1, 2, 5)", "i NOT IN (1, 2, 5)", "l IN (1, 2, 5)", "l NOT IN (1, 2, 5)", "i IN (1, NULL)",
            "bo", "NOT bo", "bo = true", "bo <> true", "bo = false",
            "u = '00000000-0000-0001-0000-000000000003'", "u <> '00000000-0000-0001-0000-000000000003'", "u = NULL", "u <> NULL",
            "g = #u33", "g <> #u33", "g = NULL", "str = NULL", "str <> NULL", "v = NULL", "v <> NULL",
            "i + 1 > 3", "i * 2 = 4", "i - l > 0", "l + 1 > 3", "i / 2 = 1", "l / i > 0", "d + 1 > 1.5", "d * d < 0.3", "d / i > 0.1",
            "f + 1 > 1.5", "d + f > 1", "i + d > 1", "-i > 1", "-d > 0.2", "s + b > 3", "i + b > 3", "l + i < 10",
            "i > 1 AND d > 0.2", "i > 1 OR d > 0.2", "i > 1 AND d > 0.2 AND sym = 'a' AND bo", "NOT (i > 1 AND d > 0.2)", "NOT (i > 1 OR sym = 'b')",
            "(i > 1 OR l < 2) AND (d > 0.2 OR f < 0.1)", "i > $1 AND l < $2 AND d < $3", "i BETWEEN 1 AND 4", "d >= 0.1 AND d <= 0.5",
            "l NOT BETWEEN 1 AND 4", "ts BETWEEN 50 AND 5_000", "sym = 'a' OR sym = 'c' OR i = 1"
    };

    @Test
    public void testArithmeticOfTwoTypesComputesTheValuesOfLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final ObjList<Row> tableRows = readRows();
            final StringSink expected = new StringSink();
            for (String[] pair : new String[][]{{"l", "i"}, {"l", "s"}, {"d", "i"}, {"d", "l"}, {"d", "f"}, {"d", "s"}, {"f", "i"}}) {
                for (String operator : new String[]{" + ", " - ", " * ", " / "}) {
                    final String expr1 = pair[0] + operator + pair[1];
                    evalArithmeticPair(tableRows, pair[0], operator.trim(), pair[1], expected);
                    TestUtils.assertEquals(expr1, expected, printBatch("SELECT x, " + expr1 + " value FROM t"));

                    final String expr2 = pair[1] + operator + pair[0];
                    evalArithmeticPair(tableRows, pair[1], operator.trim(), pair[0], expected);
                    TestUtils.assertEquals(expr2, expected, printBatch("SELECT x, " + expr2 + " value FROM t"));
                }
            }
            for (String divisor : new String[]{"0", "1", "-1", "2", "-2", "7", "-7", "1_024", "4_611_686_018_427_387_904"}) {
                final long div = Long.parseLong(divisor.replace("_", ""));
                final String divExpr = "l / " + divisor;
                evalDivRem(tableRows, 0, div, expected);
                TestUtils.assertEquals(divExpr, expected, printBatch("SELECT x, " + divExpr + " value FROM t"));

                final String remExpr = "l % " + divisor;
                evalDivRem(tableRows, 1, div, expected);
                TestUtils.assertEquals(remExpr, expected, printBatch("SELECT x, " + remExpr + " value FROM t"));

                final String mulDivExpr = "(l * 1_000_003) / " + divisor;
                evalDivRem(tableRows, 2, div, expected);
                TestUtils.assertEquals(mulDivExpr, expected, printBatch("SELECT x, " + mulDivExpr + " value FROM t"));
            }
        });
    }

    @Test
    public void testFiltersKeepTheRowsOfLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final ObjList<Row> tableRows = readRows();
            final short geoU33 = (short) GeoHashes.fromString("u33");
            bindVariableService.clear();
            bindVariableService.setInt(0, BIND_INT);
            bindVariableService.setLong(1, BIND_LONG);
            bindVariableService.setDouble(2, BIND_DOUBLE);
            bindVariableService.setTimestamp(3, BIND_TS);
            bindVariableService.setStr(4, BIND_STR);

            final StringSink failures = new StringSink();
            final StringSink expected = new StringSink();
            final int previousJitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                for (String predicate : PREDICATES) {
                    expected.clear();
                    expected.put("x\n");
                    for (int r = 0, n = tableRows.size(); r < n; r++) {
                        final Row row = tableRows.getQuick(r);
                        if (evalPredicate(row, predicate, geoU33)) {
                            expected.put(row.x).put('\n');
                        }
                    }
                    final String actual = printBatch("SELECT x FROM t WHERE " + predicate);
                    if (!expected.toString().equals(actual)) {
                        failures.put("batch: ").put(predicate).put('\n');
                    }
                }
                for (String[] comparison : COMPARISONS) {
                    for (int i = 1; i < comparison.length; i++) {
                        for (String operator : OPERATORS) {
                            for (int dir = 0; dir < 2; dir++) {
                                final String lhs = dir == 0 ? comparison[0] : comparison[i];
                                final String rhs = dir == 0 ? comparison[i] : comparison[0];
                                final String predicate = lhs + ' ' + operator + ' ' + rhs;
                                expected.clear();
                                expected.put("x\n");
                                for (int r = 0, n = tableRows.size(); r < n; r++) {
                                    final Row row = tableRows.getQuick(r);
                                    if (evalComparison(row, lhs, operator, rhs)) {
                                        expected.put(row.x).put('\n');
                                    }
                                }
                                final String actual = printBatch("SELECT x FROM t WHERE " + predicate);
                                if (!expected.toString().equals(actual)) {
                                    failures.put("batch: ").put(predicate).put('\n');
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(previousJitMode);
            }
            TestUtils.assertEquals("", failures);
        });
    }

    private static int addInt(int a, int b) {
        return a == Numbers.INT_NULL || b == Numbers.INT_NULL ? Numbers.INT_NULL : a + b;
    }

    private static long addLong(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL ? Numbers.LONG_NULL : a + b;
    }

    private static boolean cmpChar(char a, String op, char b) {
        return switch (op) {
            case "=" -> a == b;
            case "<>" -> a != b;
            case "<" -> a != Numbers.CHAR_NULL && b != Numbers.CHAR_NULL && a < b;
            case ">=" -> a != Numbers.CHAR_NULL && b != Numbers.CHAR_NULL && a >= b;
            case ">" -> a != Numbers.CHAR_NULL && b != Numbers.CHAR_NULL && a > b;
            case "<=" -> a != Numbers.CHAR_NULL && b != Numbers.CHAR_NULL && a <= b;
            default -> throw new IllegalArgumentException(op);
        };
    }

    private static boolean cmpDouble(double a, String op, double b) {
        final boolean eq = Numbers.equals(a, b);
        return switch (op) {
            case "=" -> eq;
            case "<>" -> !eq;
            case "<" -> !eq && a < b;
            case ">=" -> eq || a > b;
            case ">" -> !eq && a > b;
            case "<=" -> eq || a < b;
            default -> throw new IllegalArgumentException(op);
        };
    }

    private static boolean cmpIPv4(int a, String op, int b) {
        return switch (op) {
            case "=" -> a == b;
            case "<>" -> a != b;
            case "<" -> Numbers.lessThanIPv4(a, b, false);
            case ">=" -> Numbers.lessThanIPv4(a, b, true);
            case ">" -> Numbers.lessThanIPv4(b, a, false);
            case "<=" -> Numbers.lessThanIPv4(b, a, true);
            default -> throw new IllegalArgumentException(op);
        };
    }

    private static boolean cmpInt(int a, String op, int b) {
        return switch (op) {
            case "=" -> a == b;
            case "<>" -> a != b;
            case "<" -> Numbers.lessThan(a, b, false);
            case ">=" -> Numbers.lessThan(a, b, true);
            case ">" -> Numbers.lessThan(b, a, false);
            case "<=" -> Numbers.lessThan(b, a, true);
            default -> throw new IllegalArgumentException(op);
        };
    }

    private static boolean cmpLong(long a, String op, long b) {
        return switch (op) {
            case "=" -> a == b;
            case "<>" -> a != b;
            case "<" -> Numbers.lessThan(a, b, false);
            case ">=" -> Numbers.lessThan(a, b, true);
            case ">" -> Numbers.lessThan(b, a, false);
            case "<=" -> Numbers.lessThan(b, a, true);
            default -> throw new IllegalArgumentException(op);
        };
    }

    private static void createTable() throws SqlException {
        execute("""
                CREATE TABLE t AS (
                    SELECT x, rnd_byte(-3, 5) b, rnd_short(-3, 5) s, rnd_int(-3, 5, 4) i, rnd_long(-3, 5, 4) l,
                        CASE WHEN x % 5 = 0 THEN 0.1::FLOAT ELSE rnd_float(4) END f, CASE WHEN x % 5 = 1 THEN 0.1 ELSE rnd_double(4) END d,
                        (x * 7)::TIMESTAMP ts, rnd_date(50::DATE, 150::DATE, 4) dt, rnd_char() c, rnd_int(1, 9, 4)::IPV4 ip,
                        rnd_symbol('a', 'b', 'c', NULL) sym, rnd_boolean() bo, rnd_str(1, 3, 4) str, rnd_varchar(1, 3, 4) v,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE to_uuid(x % 4, 1) END u, rnd_geohash(15) g
                    FROM long_sequence(3_000)
                )""");
        execute("""
                INSERT INTO t (x, b, s, i, l, f, d, ts, dt, ip) VALUES
                    (3_001, -128, -32_768, -2_147_483_647, -9_223_372_036_854_775_807, -0.0, -0.0, 1, 1, '0.0.0.7'),
                    (3_002, 127, 32_767, 2_147_483_647, 9_223_372_036_854_775_807, 1e30, 1e300, 2, 2, '200.0.0.7'),
                    (3_003, 0, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                    (3_004, 0, 0, 0, 0, 0.5, 0.5, 100, 100, '255.255.255.255'),
                    (3_005, 0, 0, 0, 0, 0.1, 0.1 + 0.00000000005, 0, 0, '128.0.0.0'),
                    (3_006, 0, 0, 0, 0, 1e-40, 0.1 - 0.00000000015, 0, 0, '127.255.255.255'),
                    (3_007, 1, 1, 1, 1, 1.0 + 0.00000000005, 5e-324, 0, 0, NULL)
                """);
        execute("ALTER TABLE t ADD COLUMN top INT");
        execute("INSERT INTO t (x, i, l, d, f, sym, top) SELECT 4_000 + x, x % 5, x % 3, x / 10.0, x / 10.0, 'd', x % 4 FROM long_sequence(100)");
    }

    private static int divInt(int a, int b) {
        return a == Numbers.INT_NULL || b == Numbers.INT_NULL || b == 0 ? Numbers.INT_NULL : a / b;
    }

    private static long divLong(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL || b == 0 ? Numbers.LONG_NULL : a / b;
    }

    private static void evalArithmeticPair(ObjList<Row> rows, String lhs, String op, String rhs, StringSink sink) {
        sink.clear();
        sink.put("x\tvalue\n");
        // In QuestDB, 0.1::FLOAT parses as DOUBLE, so CASE(0.1::FLOAT, rnd_float(4)) escalates column f to DOUBLE.
        final boolean isDouble = lhs.equals("d") || rhs.equals("d") || lhs.equals("f") || rhs.equals("f");
        for (int r = 0, n = rows.size(); r < n; r++) {
            final Row row = rows.getQuick(r);
            sink.put(row.x).put('\t');
            if (isDouble) {
                final double a = row.asDouble(lhs);
                final double b = row.asDouble(rhs);
                final double res = switch (op) {
                    case "+" -> a + b;
                    case "-" -> a - b;
                    case "*" -> a * b;
                    case "/" -> a / b;
                    default -> throw new IllegalArgumentException(op);
                };
                if (Numbers.isFinite(res)) {
                    sink.put(res);
                } else {
                    sink.put("null");
                }
            } else {
                final long a = row.asLong(lhs);
                final long b = row.asLong(rhs);
                final long res = switch (op) {
                    case "+" -> addLong(a, b);
                    case "-" -> subLong(a, b);
                    case "*" -> mulLong(a, b);
                    case "/" -> divLong(a, b);
                    default -> throw new IllegalArgumentException(op);
                };
                sink.put(res);
            }
            sink.put('\n');
        }
    }

    private static boolean evalComparison(Row row, String lhs, String op, String rhs) {
        if (lhs.equals("c") || rhs.equals("c")) {
            return cmpChar(evalChar(row, lhs), op, evalChar(row, rhs));
        }
        if (lhs.equals("ip") || rhs.equals("ip")) {
            return cmpIPv4(evalIPv4(row, lhs), op, evalIPv4(row, rhs));
        }
        if (lhs.equals("ts") || rhs.equals("ts") || lhs.equals("dt") || rhs.equals("dt")) {
            return cmpLong(evalTemporal(row, lhs), op, evalTemporal(row, rhs));
        }
        if (lhs.equals("d") || rhs.equals("d") || lhs.equals("f") || rhs.equals("f")) {
            return cmpDouble(evalDouble(row, lhs), op, evalDouble(row, rhs));
        }
        if (lhs.equals("l") || rhs.equals("l") || lhs.equals("3_000_000_000") || rhs.equals("3_000_000_000")) {
            return cmpLong(evalLong(row, lhs), op, evalLong(row, rhs));
        }
        return cmpInt(evalInt(row, lhs), op, evalInt(row, rhs));
    }

    private static char evalChar(Row row, String token) {
        return switch (token) {
            case "c" -> row.c;
            case "'c'" -> 'c';
            case "NULL" -> Numbers.CHAR_NULL;
            default -> throw new IllegalArgumentException(token);
        };
    }

    private static void evalDivRem(ObjList<Row> rows, int kind, long div, StringSink sink) {
        sink.clear();
        sink.put("x\tvalue\n");
        for (int r = 0, n = rows.size(); r < n; r++) {
            final Row row = rows.getQuick(r);
            final long res = switch (kind) {
                case 0 -> divLong(row.l, div);
                case 1 -> remLong(row.l, div);
                case 2 -> divLong(mulLong(row.l, 1_000_003L), div);
                default -> throw new IllegalArgumentException("kind=" + kind);
            };
            sink.put(row.x).put('\t').put(res).put('\n');
        }
    }

    private static double evalDouble(Row row, String token) {
        return switch (token) {
            case "b" -> row.b;
            case "s" -> row.s;
            case "i" -> Numbers.intToDouble(row.i);
            case "l" -> row.l == Numbers.LONG_NULL ? Double.NaN : (double) row.l;
            case "f" -> row.f;
            case "d" -> row.d;
            case "NULL" -> Double.NaN;
            case "$3" -> BIND_DOUBLE;
            default -> Double.parseDouble(token.replace("_", ""));
        };
    }

    private static int evalIPv4(Row row, String token) {
        return switch (token) {
            case "ip" -> row.ip;
            case "'0.0.0.7'" -> IPV4_0_0_0_7;
            case "'200.0.0.7'" -> IPV4_200_0_0_7;
            case "NULL" -> Numbers.IPv4_NULL;
            default -> throw new IllegalArgumentException(token);
        };
    }

    private static int evalInt(Row row, String token) {
        return switch (token) {
            case "b" -> row.b;
            case "s" -> row.s;
            case "i" -> row.i;
            case "top" -> row.top;
            case "NULL" -> Numbers.INT_NULL;
            case "$1" -> BIND_INT;
            default -> Integer.parseInt(token.replace("_", ""));
        };
    }

    private static long evalLong(Row row, String token) {
        return switch (token) {
            case "b" -> row.b;
            case "s" -> row.s;
            case "i" -> Numbers.intToLong(row.i);
            case "l" -> row.l;
            case "NULL" -> Numbers.LONG_NULL;
            case "$2" -> BIND_LONG;
            default -> Long.parseLong(token.replace("_", ""));
        };
    }

    private static boolean evalPredicate(Row row, String predicate, short geoU33) {
        return switch (predicate) {
            case "sym = 'a'" -> "a".equals(row.sym);
            case "sym <> 'a'" -> !"a".equals(row.sym);
            case "sym = 'none'" -> "none".equals(row.sym);
            case "sym <> 'none'" -> !"none".equals(row.sym);
            case "sym = NULL" -> row.sym == null;
            case "sym <> NULL" -> row.sym != null;
            case "sym = $5" -> BIND_STR.equals(row.sym);
            case "sym <> $5" -> !BIND_STR.equals(row.sym);
            case "sym IN ('a', 'c')" -> "a".equals(row.sym) || "c".equals(row.sym);
            case "sym NOT IN ('a', 'c')" -> !"a".equals(row.sym) && !"c".equals(row.sym);
            case "sym IN ('a', 'none', NULL)" -> "a".equals(row.sym) || "none".equals(row.sym) || row.sym == null;
            case "i IN (1, 2, 5)" -> row.i == 1 || row.i == 2 || row.i == 5;
            case "i NOT IN (1, 2, 5)" -> row.i != 1 && row.i != 2 && row.i != 5;
            case "l IN (1, 2, 5)" -> row.l == 1L || row.l == 2L || row.l == 5L;
            case "l NOT IN (1, 2, 5)" -> row.l != 1L && row.l != 2L && row.l != 5L;
            case "i IN (1, NULL)" -> row.i == 1 || row.i == Numbers.INT_NULL;
            case "bo", "bo = true" -> row.bo;
            case "NOT bo", "bo <> true", "bo = false" -> !row.bo;
            case "u = '00000000-0000-0001-0000-000000000003'" -> row.uLo == 3L && row.uHi == 1L;
            case "u <> '00000000-0000-0001-0000-000000000003'" -> row.uLo != 3L || row.uHi != 1L;
            case "u = NULL" -> Uuid.isNull(row.uLo, row.uHi);
            case "u <> NULL" -> !Uuid.isNull(row.uLo, row.uHi);
            case "g = #u33" -> row.g == geoU33;
            case "g <> #u33" -> row.g != geoU33;
            case "g = NULL" -> row.g == (short) GeoHashes.NULL;
            case "str = NULL" -> row.str == null;
            case "str <> NULL" -> row.str != null;
            case "v = NULL" -> row.v == null;
            case "v <> NULL" -> row.v != null;
            case "i + 1 > 3" -> cmpInt(addInt(row.i, 1), ">", 3);
            case "i * 2 = 4" -> cmpInt(mulInt(row.i, 2), "=", 4);
            case "i - l > 0" -> cmpLong(subLong(Numbers.intToLong(row.i), row.l), ">", 0L);
            case "l + 1 > 3" -> cmpLong(addLong(row.l, 1L), ">", 3L);
            case "i / 2 = 1" -> cmpInt(divInt(row.i, 2), "=", 1);
            case "l / i > 0" -> cmpLong(divLong(row.l, Numbers.intToLong(row.i)), ">", 0L);
            case "d + 1 > 1.5" -> cmpDouble(row.d + 1.0, ">", 1.5);
            case "d * d < 0.3" -> cmpDouble(row.d * row.d, "<", 0.3);
            case "d / i > 0.1" -> {
                final double q = row.d / Numbers.intToDouble(row.i);
                yield cmpDouble(Numbers.isFinite(q) ? q : Double.NaN, ">", 0.1);
            }
            case "f + 1 > 1.5" -> cmpDouble(row.f + 1.0, ">", 1.5);
            case "d + f > 1" -> cmpDouble(row.d + row.f, ">", 1.0);
            case "i + d > 1" -> cmpDouble(Numbers.intToDouble(row.i) + row.d, ">", 1.0);
            case "-i > 1" -> cmpInt(row.i == Numbers.INT_NULL ? Numbers.INT_NULL : -row.i, ">", 1);
            case "-d > 0.2" -> cmpDouble(-row.d, ">", 0.2);
            case "s + b > 3" -> cmpInt(addInt(row.s, row.b), ">", 3);
            case "i + b > 3" -> cmpInt(addInt(row.i, row.b), ">", 3);
            case "l + i < 10" -> cmpLong(addLong(row.l, Numbers.intToLong(row.i)), "<", 10L);
            case "i > 1 AND d > 0.2" -> cmpInt(row.i, ">", 1) && cmpDouble(row.d, ">", 0.2);
            case "i > 1 OR d > 0.2" -> cmpInt(row.i, ">", 1) || cmpDouble(row.d, ">", 0.2);
            case "i > 1 AND d > 0.2 AND sym = 'a' AND bo" ->
                    cmpInt(row.i, ">", 1) && cmpDouble(row.d, ">", 0.2) && "a".equals(row.sym) && row.bo;
            case "NOT (i > 1 AND d > 0.2)" -> !(cmpInt(row.i, ">", 1) && cmpDouble(row.d, ">", 0.2));
            case "NOT (i > 1 OR sym = 'b')" -> !(cmpInt(row.i, ">", 1) || "b".equals(row.sym));
            case "(i > 1 OR l < 2) AND (d > 0.2 OR f < 0.1)" ->
                    (cmpInt(row.i, ">", 1) || cmpLong(row.l, "<", 2L)) && (cmpDouble(row.d, ">", 0.2) || cmpDouble(row.f, "<", 0.1));
            case "i > $1 AND l < $2 AND d < $3" ->
                    cmpInt(row.i, ">", BIND_INT) && cmpLong(row.l, "<", BIND_LONG) && cmpDouble(row.d, "<", BIND_DOUBLE);
            case "i BETWEEN 1 AND 4" -> cmpInt(row.i, ">=", 1) && cmpInt(row.i, "<=", 4);
            case "d >= 0.1 AND d <= 0.5" -> cmpDouble(row.d, ">=", 0.1) && cmpDouble(row.d, "<=", 0.5);
            case "l NOT BETWEEN 1 AND 4" -> !(cmpLong(row.l, ">=", 1L) && cmpLong(row.l, "<=", 4L));
            case "ts BETWEEN 50 AND 5_000" -> cmpLong(row.ts, ">=", 50L) && cmpLong(row.ts, "<=", 5_000L);
            case "sym = 'a' OR sym = 'c' OR i = 1" ->
                    Objects.equals("a", row.sym) || Objects.equals("c", row.sym) || row.i == 1;
            default -> throw new IllegalArgumentException(predicate);
        };
    }

    private static long evalTemporal(Row row, String token) {
        return switch (token) {
            case "ts" -> row.ts;
            case "dt" -> row.dt;
            case "'1970-01-01T00:00:00.000100'", "'1970-01-01T00:00:00.100'" -> 100L;
            case "NULL" -> Numbers.LONG_NULL;
            case "$4" -> BIND_TS;
            default -> throw new IllegalArgumentException(token);
        };
    }

    private static int mulInt(int a, int b) {
        return a == Numbers.INT_NULL || b == Numbers.INT_NULL ? Numbers.INT_NULL : a * b;
    }

    private static long mulLong(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL ? Numbers.LONG_NULL : a * b;
    }

    private static String printBatch(String sql) throws SqlException {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink rows = new StringSink();
            printSql(sql, rows);
            return rows.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static ObjList<Row> readRows() throws SqlException {
        final ObjList<Row> rows = new ObjList<>(3_200);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select("SELECT x, b, s, i, l, f, d, ts, dt, c, ip, sym, bo, str, v, u, g, top FROM t");
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final CharSequence symCs = rec.getSymA(11);
                final CharSequence strCs = rec.getStrA(13);
                final Utf8Sequence varSeq = rec.getVarcharA(14);
                rows.add(new Row(
                        rec.getLong(0),
                        rec.getByte(1),
                        rec.getShort(2),
                        rec.getInt(3),
                        rec.getLong(4),
                        rec.getDouble(5),
                        rec.getDouble(6),
                        rec.getTimestamp(7),
                        rec.getDate(8),
                        rec.getChar(9),
                        rec.getIPv4(10),
                        symCs != null ? symCs.toString() : null,
                        rec.getBool(12),
                        strCs != null ? strCs.toString() : null,
                        varSeq != null ? varSeq.toString() : null,
                        rec.getLong128Lo(15),
                        rec.getLong128Hi(15),
                        rec.getGeoShort(16),
                        rec.getInt(17)
                ));
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        return rows;
    }

    private static long remLong(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL || b == 0 ? Numbers.LONG_NULL : a % b;
    }

    private static long subLong(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL ? Numbers.LONG_NULL : a - b;
    }

    private record Row(
            long x,
            byte b,
            short s,
            int i,
            long l,
            double f,
            double d,
            long ts,
            long dt,
            char c,
            int ip,
            String sym,
            boolean bo,
            String str,
            String v,
            long uLo,
            long uHi,
            short g,
            int top
    ) {
        private double asDouble(String col) {
            return switch (col) {
                case "d" -> d;
                case "f" -> f;
                case "i" -> Numbers.intToDouble(i);
                case "l" -> l == Numbers.LONG_NULL ? Double.NaN : (double) l;
                case "s" -> s;
                default -> throw new IllegalArgumentException(col);
            };
        }

        private long asLong(String col) {
            return switch (col) {
                case "l" -> l;
                case "i" -> Numbers.intToLong(i);
                case "s" -> s;
                default -> throw new IllegalArgumentException(col);
            };
        }
    }
}
