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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.std.Decimal256;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;

/**
 * Compares the decimal operations of the Rust expression engine with LEGACY's functions: each query
 * projects expressions of a table, LEGACY runs it, and the program that {@link NativeExpressionLowering}
 * writes for the bound expressions of its plan evaluates over the memory of the same columns. Every cell must hold the
 * same bits, and a cell that fails on one side must fail on the other with the same exception and message, see
 * {@link NativeExpressionComparison}.
 */
public class NativeDecimalExpressionTest extends AbstractCairoTest {
    private static final int[][] DECIMALS = {
            {1, 0}, {2, 2}, {4, 1}, {9, 4}, {9, 9}, {18, 0}, {18, 2}, {18, 18}, {19, 0}, {38, 6}, {38, 38}, {50, 5}, {76, 0}, {76, 30}, {76, 76}
    };
    private static final String[] INTEGERS = {"BYTE", "SHORT", "INT", "LONG"};
    private static final int ROWS = 517;

    @Test
    public void testArithmeticAndComparisons() throws Exception {
        assertDecimals((rnd, t) -> {
            for (String left : columns("a")) {
                for (String right : columns("b")) {
                    if (left.startsWith("a_i") && right.startsWith("b_i")) {
                        continue;
                    }
                    t.compare(
                            left + " + " + right, left + " - " + right, left + " * " + right, left + " / " + right, left + " % " + right,
                            left + " = " + right, left + " != " + right, left + " < " + right, left + " >= " + right,
                            left + " > " + right, left + " <= " + right,
                            "nullif(" + left + ", " + right + ")", "greatest(" + left + ", " + right + ")", "least(" + left + ", " + right + ")",
                            "coalesce(" + left + ", " + right + ")", "CASE WHEN flag THEN " + left + " ELSE " + right + " END",
                            left + " BETWEEN " + right + " AND " + "a" + right.substring(1)
                    );
                }
            }
            t.assertOperations("ADD_DECIMAL", "SUB_DECIMAL", "MUL_DECIMAL", "DIV_DECIMAL", "REM_DECIMAL", "EQ_DECIMAL", "LT_DECIMAL",
                    "BETWEEN_DECIMAL", "NULLIF", "GREATEST", "LEAST", "COALESCE", "CASE");
            t.assertMessages(
                    "'+' operation failed: Overflow in scale adjustment: multiplying by N^N exceeds N-bit capacity",
                    "'+' operation failed: Overflow in addition: result exceeds maximum precision",
                    "'-' operation failed: Overflow in addition: result exceeds maximum precision",
                    "'*' operation failed: Overflow in multiplication: result exceeds maximum precision",
                    "'*' operation failed: Overflow in multiplication (N-bit × N-bit): product exceeds N-bit capacity",
                    "'*' operation failed: Invalid scale: N",
                    "'/' operation failed: Overflow in scale adjustment: multiplying by N^N exceeds N-bit capacity",
                    "'/' operation failed: Division by zero",
                    "'%' operation failed: Division by zero"
            );
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        assertDecimals((rnd, t) -> {
            for (int[] type : DECIMALS) {
                final int code = ColumnType.getDecimalType(type[0], type[1]);
                for (int k = 0; k < 4; k++) {
                    final Decimal256 value = decimal(rnd, type[0], type[1]);
                    final int places = type[1] - type[0] - 1 + rnd.nextInt(type[0] + 3);
                    bindVariableService.clear();
                    bindVariableService.setDecimal(0, value.getHh(), value.getHl(), value.getLh(), value.getLl(), code);
                    bindVariableService.setInt(1, places);
                    final String column = column("a", type);
                    t.compare(column + " + $1", "$1 - " + column, column + " < $1", column + " * $1", "$1 / " + column,
                            "round(" + column + ", $2)", "round_up($1, $2)", "nullif(" + column + ", $1)");
                }
            }
            t.assertOperations("ADD_DECIMAL", "SUB_DECIMAL", "LT_DECIMAL", "MUL_DECIMAL", "DIV_DECIMAL", "ROUND_DECIMAL", "ROUND_UP_DECIMAL");
        });
    }

    @Test
    public void testCasts() throws Exception {
        assertDecimals((rnd, t) -> {
            final String[] targets = new String[DECIMALS.length + INTEGERS.length + 2];
            for (int i = 0; i < DECIMALS.length; i++) {
                targets[i] = "DECIMAL(" + DECIMALS[i][0] + "," + DECIMALS[i][1] + ")";
            }
            System.arraycopy(INTEGERS, 0, targets, DECIMALS.length, INTEGERS.length);
            targets[targets.length - 2] = "DOUBLE";
            targets[targets.length - 1] = "FLOAT";
            for (int[] type : DECIMALS) {
                compareCasts(t, column("a", type), targets);
            }
            for (String column : new String[]{"a_ibyte", "a_ishort", "a_iint", "a_ilong", "d", "f", "a_date", "a_ts", "a_nano"}) {
                compareCasts(t, column, Arrays.copyOf(targets, DECIMALS.length));
            }
            t.assertOperations("CAST");
        });
    }

    @Test
    public void testConstants() throws Exception {
        assertDecimals((rnd, t) -> {
            for (int[] type : DECIMALS) {
                for (int[] other : DECIMALS) {
                    final String column = column("a", type);
                    final Decimal256 value = decimal(rnd, other[0], other[1]);
                    final String constant = (value.isNull() ? "NULL" : "'" + value + "'") + "::DECIMAL(" + other[0] + "," + other[1] + ")";
                    t.compare(
                            column + " + " + constant, constant + " - " + column, column + " * " + constant, column + " / " + constant,
                            constant + " / " + column, column + " % " + constant, column + " = " + constant, constant + " < " + column,
                            column + " BETWEEN " + constant + " AND b_" + type[0] + "_" + type[1], "nullif(" + column + ", " + constant + ")",
                            "greatest(" + column + ", " + constant + ")", "coalesce(" + column + ", " + constant + ")",
                            column + " + NULL::DECIMAL(" + other[0] + "," + other[1] + ")", column + " * 3", column + " / 7", "13 % " + column,
                            column + " > 2", column + " BETWEEN -1 AND 1"
                    );
                }
            }
            t.assertOperations("ADD_DECIMAL", "SUB_DECIMAL", "MUL_DECIMAL", "DIV_DECIMAL", "REM_DECIMAL", "EQ_DECIMAL", "LT_DECIMAL",
                    "BETWEEN_DECIMAL", "NULLIF", "GREATEST", "COALESCE");
        });
    }

    @Test
    public void testConstantsOutOfTheTypeOfAChoice() throws Exception {
        // the type has 76 digits, 4 of them after the point: a constant of 76 digits before it fails, though no row chooses it
        final String digits = "9".repeat(76);
        final String constant = "'" + digits + "'::DECIMAL(76,0)";
        final String message = "inconvertible value: " + digits + " [DECIMAL(76,0) -> DECIMAL(76,4)]";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DECIMAL(9,4), k INT, flag BOOLEAN)");
            execute("INSERT INTO t VALUES (1.5m, 1, true)");
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, "d, k, flag", "t");
            for (String projection : new String[]{
                    "coalesce(d, " + constant + ")",
                    "CASE WHEN flag THEN d WHEN k = 2 THEN " + constant + " END",
                    "CASE WHEN flag THEN d ELSE " + constant + " END",
                    "CASE k WHEN 1 THEN d WHEN 2 THEN " + constant + " END",
                    "CASE k WHEN 1 THEN d ELSE " + constant + " END"
            }) {
                final String sql = "SELECT " + projection + " FROM t";
                final int position = sql.indexOf("::");
                assertExceptionNoLeakCheck(sql, position, message);
                t.compareRejected(projection, position, message);
            }
            // a constant that fits converts, and one that is NULL is no value
            t.assertValues("coalesce(nullif(d, 1.5m), 2m) = 2m", "true");
            t.assertValues("CASE WHEN flag THEN NULL ELSE d END IS NULL", "true");
        });
    }

    /**
     * The greatest and the least of a decimal and an instant, whose number counts milliseconds or less.
     */
    @Test
    public void testExtremesWithInstants() throws Exception {
        assertDecimals((rnd, t) -> {
            for (int[] type : DECIMALS) {
                final String a = column("a", type);
                for (String name : new String[]{"greatest", "least"}) {
                    t.compare(name + "(" + a + ", a_date)", name + "(a_ts, " + a + ")", name + "(" + a + ", a_nano)",
                            name + "(a_date, " + a + ", a_ts, 7)", name + "(" + a + ", NULL, a_ts)");
                }
            }
            t.assertOperations("GREATEST", "LEAST");
        });
    }

    @Test
    public void testNestedExpressions() throws Exception {
        // an operation that fails feeds others: which of the failures of a row Java raises depends on its order
        assertDecimals((rnd, t) -> {
            t.withLazyBounds();
            // Pin an exact widening cast forwarded inside COALESCE so implicit conversion errors report the cast position.
            t.compare(
                    "coalesce(a_76_76 / nullif(b_19_0, 0::DECIMAL(4,2)), b_18_2::DECIMAL(30,2))",
                    "coalesce(a_76_76, (b_18_2 / b_19_0)::DECIMAL(30,2))"
            );
            for (int[] type : DECIMALS) {
                final String a = column("a", type);
                final String b = column("b", DECIMALS[rnd.nextInt(DECIMALS.length)]);
                final String c = column("b", DECIMALS[rnd.nextInt(DECIMALS.length)]);
                t.compare(
                        "a_ilong::DECIMAL(12,3) + " + a + "::DECIMAL(20,3)",
                        "CASE WHEN flag THEN " + a + " / " + b + " ELSE " + c + "::DECIMAL(76,10) END",
                        "coalesce(" + a + " / nullif(" + b + ", 0::DECIMAL(4,2)), " + c + "::DECIMAL(30,2))",
                        "nullif(" + a + ", " + b + "::DECIMAL(5,2))",
                        "nullif(" + a + ", " + b + "::DECIMAL(" + type[0] + "," + type[1] + "))",
                        a + " BETWEEN " + b + "::DECIMAL(9,2) AND " + c + "::DECIMAL(18,0)",
                        "round(" + a + "::DECIMAL(18,4), " + b + "::INT)",
                        "(" + a + " + " + b + ") * " + c + " - " + a,
                        "greatest(" + a + "::DECIMAL(16,2), " + b + "::DECIMAL(17,3), " + c + ", a_iint)",
                        "least(" + a + ", NULL, " + b + ")",
                        "(" + a + " < " + b + "::DECIMAL(7,1)) AND (" + c + "::DECIMAL(8,0) > 1)"
                );
            }
        });
    }

    @Test
    public void testRoundings() throws Exception {
        assertDecimals((rnd, t) -> {
            final String[] names = {"round", "round_up", "round_down", "round_half_even", "ceil", "floor"};
            for (int[] type : DECIMALS) {
                final String column = column("a", type);
                t.compare("abs(" + column + ")", "-" + column, "sign(" + column + ")", "ceil(" + column + ")", "floor(" + column + ")",
                        "round(" + column + ")");
                final int first = type[1] - type[0] - 2;
                for (String name : names) {
                    final ObjList<String> expressions = new ObjList<>();
                    expressions.add(name + "(" + column + ", places)");
                    expressions.add(name + "(" + column + ", NULL)");
                    for (int places = first; places <= type[1] + 1; places++) {
                        // every number of places of the narrow types, and those near the ends of the wide ones
                        if (type[0] <= 9 || places < first + 5 || places > type[1] - 3 || Math.abs(places) < 3) {
                            expressions.add(name + "(" + column + ", " + places + ")");
                        }
                    }
                    final String[] sql = new String[expressions.size()];
                    for (int i = 0; i < sql.length; i++) {
                        sql[i] = expressions.getQuick(i);
                    }
                    t.compare(sql);
                }
            }
            t.assertOperations("ABS_DECIMAL", "NEG_DECIMAL", "SIGN_DECIMAL", "CEIL_DECIMAL", "FLOOR_DECIMAL", "ROUND_DECIMAL",
                    "ROUND_UP_DECIMAL", "ROUND_DOWN_DECIMAL", "ROUND_HALF_EVEN_DECIMAL");
            t.assertMessages("'round' operation failed: Overflow in rounding: result exceeds DECIMAL(N,N)");
        });
    }

    /**
     * The key of a CASE is stored in the digits of its values, which the WHEN values may exceed.
     */
    @Test
    public void testSwitchKeyWithFewerDigitsThanItsType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d1 DECIMAL(2,1), d2 DECIMAL(4,1), d3 DECIMAL(9,1), d4 DECIMAL(18,1), d5 DECIMAL(38,1), d6 DECIMAL(76,1), i INT)");
            execute("INSERT INTO t VALUES (1.5m, 1.5m, 1.5m, 1.5m, 1.5m, 1.5m, 1), (-1m, -1m, -1m, -1m, -1m, -1m, 2),"
                    + " (NULL, NULL, NULL, NULL, NULL, NULL, 3), (9.9m, 9.9m, 9.9m, 9.9m, 9.9m, 9.9m, 4), (0m, 0m, 0m, 0m, 0m, 0m, 5)");
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, "d1, d2, d3, d4, d5, d6, i", "t");
            for (String column : new String[]{"d1", "d2", "d3", "d4", "d5", "d6"}) {
                final String[] keys = {column, column + "::DECIMAL(76,1)", column + "::DECIMAL(76,4)", column + "::DECIMAL(38,2)", "(" + column + " + 0m)"};
                for (String key : keys) {
                    t.assertValues("CASE " + key + " WHEN 1.5m THEN 1 WHEN -1 THEN 2 WHEN NULL THEN 3 ELSE 0 END", "1", "2", "3", "0", "0");
                    // values of 11, 21 and 31 digits, which some of the keys can hold and none does
                    t.assertValues("CASE " + key + " WHEN 10000000000 THEN 1 WHEN 100000000000000000000m THEN 2 "
                            + "WHEN 1000000000000000000000000000000m THEN 3 WHEN 9.9m THEN 4 WHEN 0 THEN 5 END IN (1, 2, 3)", "false", "false", "false", "false", "false");
                    t.assertValues("CASE " + key + " WHEN 10000000000 THEN 1 WHEN 100000000000000000000m THEN 2 "
                            + "WHEN 1000000000000000000000000000000m THEN 3 WHEN 9.9m THEN 4 WHEN 0 THEN 5 ELSE 6 END", "6", "6", "6", "4", "5");
                }
            }
            t.assertOperations("SWITCH");
        });
    }

    @Test
    public void testTestsCoverEveryDecimalOperation() {
        // a new decimal operation must join the tests of this class, and the engine
        final Set<String> names = new TreeSet<>();
        for (ScalarLowering.Operation operation : ScalarLowering.Operation.values()) {
            if (operation.name().endsWith("_DECIMAL")) {
                names.add(operation.name());
            }
        }
        Assert.assertEquals(Set.of(
                "ABS_DECIMAL", "ADD_DECIMAL", "BETWEEN_DECIMAL", "CEIL_DECIMAL", "DIV_DECIMAL", "EQ_DECIMAL", "FLOOR_DECIMAL", "LT_DECIMAL",
                "MUL_DECIMAL", "NEG_DECIMAL", "REM_DECIMAL", "ROUND_DECIMAL", "ROUND_DOWN_DECIMAL", "ROUND_HALF_EVEN_DECIMAL",
                "ROUND_UP_DECIMAL", "SIGN_DECIMAL", "SUB_DECIMAL"
        ), names);
    }

    private static String column(String side, int[] type) {
        return side + "_" + type[0] + "_" + type[1];
    }

    private static ObjList<String> columnNames(String side) {
        final ObjList<String> names = new ObjList<>();
        for (int[] type : DECIMALS) {
            names.add(column(side, type));
        }
        for (String integer : INTEGERS) {
            names.add(side + "_i" + integer.toLowerCase());
        }
        return names;
    }

    private static String[] columns(String side) {
        final ObjList<String> names = columnNames(side);
        final String[] result = new String[names.size()];
        for (int i = 0; i < result.length; i++) {
            result[i] = names.getQuick(i);
        }
        return result;
    }

    /**
     * NULL, zero, the largest values, powers of ten, values that end in zeros or lie half way between two others, and
     * random ones of every length.
     */
    private static Decimal256 decimal(Rnd rnd, int precision, int scale) {
        final Decimal256 result = new Decimal256();
        final BigInteger unscaled = switch (rnd.nextInt(12)) {
            case 0 -> null;
            case 1 -> BigInteger.ZERO;
            case 2 -> BigInteger.TEN.pow(precision).subtract(BigInteger.ONE);
            case 3 -> BigInteger.TEN.pow(rnd.nextInt(precision));
            case 4, 5 -> {
                final int zeros = rnd.nextInt(precision);
                final BigInteger head = digits(rnd, precision - zeros).multiply(BigInteger.TEN.pow(zeros));
                yield zeros > 0 && rnd.nextBoolean() ? head.add(BigInteger.valueOf(5).multiply(BigInteger.TEN.pow(zeros - 1))) : head;
            }
            case 6, 7 -> digits(rnd, 1 + rnd.nextInt(Math.min(precision, 3)));
            default -> digits(rnd, 1 + rnd.nextInt(precision));
        };
        if (unscaled == null) {
            result.ofNull();
            return result;
        }
        final BigInteger value = rnd.nextBoolean() ? unscaled.negate() : unscaled;
        result.of(value.shiftRight(192).longValue(), value.shiftRight(128).longValue(), value.shiftRight(64).longValue(), value.longValue(), scale);
        return result;
    }

    private static BigInteger digits(Rnd rnd, int count) {
        BigInteger value = BigInteger.ZERO;
        for (int i = 0; i < count; i++) {
            value = value.multiply(BigInteger.TEN).add(BigInteger.valueOf(rnd.nextInt(10)));
        }
        return value;
    }

    /**
     * Numbers with short and long decimals, some exactly half way between two shorter ones, and the special values.
     */
    private static double floating(Rnd rnd) {
        final double sign = rnd.nextBoolean() ? 1 : -1;
        return sign * switch (rnd.nextInt(12)) {
            case 0 -> Double.NaN;
            case 1 ->
                    new double[]{0, Double.MIN_VALUE, Double.MIN_NORMAL, Double.MAX_VALUE, Double.POSITIVE_INFINITY, 2e-3, 1e22, 1e23,
                            9_007_199_254_740_993.0, 0.3}[rnd.nextInt(10)];
            case 2, 3, 4 -> rnd.nextInt(10_000_000) / Math.pow(10, rnd.nextInt(7));
            // an exact binary fraction, whose decimal ends in 5
            case 5, 6, 7 -> (rnd.nextPositiveLong() >>> (10 + rnd.nextInt(53))) / Math.pow(2, rnd.nextInt(40));
            case 8 -> rnd.nextDouble() * Math.pow(10, rnd.nextInt(40) - 10);
            case 9 -> rnd.nextPositiveLong();
            case 10 -> Math.pow(10, rnd.nextInt(60) - 30);
            default -> rnd.nextFloat() * 1000;
        };
    }

    /**
     * A value of {@code bits} bits: NULL, an end of the range, one next to it, a small one or any.
     */
    private static long integer(Rnd rnd, int bits) {
        final long max = -1L >>> (65 - bits);
        return switch (rnd.nextInt(8)) {
            case 0 -> -max - 1;
            case 1 -> -max;
            case 2 -> max;
            case 3 -> 0;
            case 4, 5 -> rnd.nextInt(21) - 10;
            default -> rnd.nextLong() >> (64 - bits) >> rnd.nextInt(bits - 1);
        };
    }

    @Test
    public void testCompactDecimalEndToEndAndMixedConsumers() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            timestamp_sequence('2024-01-01', 1_000_000L * (1 + (x % 3))) ts,
                            (x % 5)::INT k,
                            ('g' || (x % 3))::SYMBOL k2,
                            (x % 2 = 0) flag,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE ((x - 100) * 1.25)::DECIMAL(12, 2) END a,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ((x % 17 - 8) * 0.75)::DECIMAL(12, 2) END b,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE ((x - 50) * 10.50)::DECIMAL(15, 2) END d64
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    // Ungrouped SUM / AVG over compact product, sum, negation, abs, and cast
                    "SELECT sum(a * b) sp, avg(a * b) ap, sum(a + b) ss, avg(a + b) as0, sum(-a) sn, avg(-a) an, sum(abs(a)) sa, avg(abs(a)) aa, sum(d64::DECIMAL(30, 4)) sc, avg(d64::DECIMAL(30, 4)) ac FROM t",
                    // GROUP BY
                    "SELECT k, sum(a * b) sp, avg(a * b) ap, sum(a + b) ss, avg(a + b) as0, sum(-a) sn, sum(abs(a)) sa, sum(d64::DECIMAL(30, 4)) sc FROM t GROUP BY k ORDER BY k",
                    // SAMPLE BY + FILL(PREV / NULL / LINEAR on companion column)
                    "SELECT ts, sum(a * b) sp, avg(a * b) ap, sum(k::DOUBLE) kd FROM t SAMPLE BY 5s FILL(PREV, NULL, LINEAR)",
                    "SELECT ts, sum(a + b) ss, avg(d64::DECIMAL(30, 4)) ac FROM t SAMPLE BY 5s FILL(NULL)",
                    "SELECT ts, sum(a * b) sp, avg(a * b) ap FROM t SAMPLE BY 5s FILL(PREV)",
                    // GROUPING SETS
                    "SELECT k, k2, sum(a * b) sp, avg(a + b) as0 FROM t GROUP BY GROUPING SETS ((k, k2), (k), ()) ORDER BY k, k2",
                    // Mixed consumers: SUM + MIN + MAX, SUM + COUNT
                    "SELECT k, sum(a * b) sp, min(a * b) mn, max(a * b) mx FROM t GROUP BY k ORDER BY k",
                    "SELECT k, sum(a * b) sp, count(a * b) cnt, avg(a * b) ap FROM t GROUP BY k ORDER BY k",
                    // GROUP BY a*b, ORDER BY a*b
                    "SELECT a * b p, sum(a * b) sp, count() c FROM t GROUP BY a * b ORDER BY p",
                    "SELECT k, a * b p FROM t ORDER BY p, k",
                    // JOIN
                    "SELECT sum(t1.a * t2.b) sp, avg(t1.a + t2.b) as0 FROM (SELECT k, a FROM t LIMIT 40) t1 JOIN (SELECT k, b FROM t LIMIT 40) t2 ON t1.k = t2.k",
                    // WINDOW
                    "SELECT k, ts, sum(a * b) OVER (PARTITION BY k ORDER BY ts) sp FROM t ORDER BY k, ts",
                    // FILTER (WHERE ...)
                    "SELECT k, sum(a * b) FILTER (WHERE flag) s1, avg(a * b) FILTER (WHERE NOT flag) a2, sum(d64::DECIMAL(30, 4)) FILTER (WHERE k > 1) s3 FROM t GROUP BY k ORDER BY k",
            };
            for (String sql : queries) {
                assertSqlMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testCompactDecimalOverflowCooldownRecoveryAndEmptyNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_dec (k INT, a DECIMAL(18, 2), b DECIMAL(18, 2))");
            assertSqlMatchesLegacy("SELECT sum(a * b) sp, avg(a * b) ap FROM empty_dec");
            assertSqlMatchesLegacy("SELECT k, sum(a * b) sp, avg(a * b) ap FROM empty_dec GROUP BY k ORDER BY k");

            execute("CREATE TABLE null_dec AS (SELECT (x % 4)::INT k, NULL::DECIMAL(18, 2) a, NULL::DECIMAL(18, 2) b FROM long_sequence(100))");
            assertSqlMatchesLegacy("SELECT sum(a * b) sp, avg(a * b) ap FROM null_dec");
            assertSqlMatchesLegacy("SELECT k, sum(a * b) sp, avg(a * b) ap FROM null_dec GROUP BY k ORDER BY k");

            // Span >20 batches (45_000 rows): compact early batches, overflow batch at row 5000 forcing
            // wide fallback + 16-batch cooldown, and later batches recovering back to compact.
            execute("""
                    CREATE TABLE big_dec AS (
                        SELECT
                            (x % 7)::INT k,
                            CASE
                                WHEN x = 5_000 THEN 100000000000.00m
                                WHEN x % 97 = 0 THEN NULL::DECIMAL(18, 2)
                                ELSE ((x % 200 - 100) * 0.25)::DECIMAL(18, 2)
                            END a,
                            CASE
                                WHEN x = 5_000 THEN 100000000000.00m
                                WHEN x % 101 = 0 THEN NULL::DECIMAL(18, 2)
                                ELSE ((x % 50 - 25) * 0.50)::DECIMAL(18, 2)
                            END b
                        FROM long_sequence(45_000)
                    )
                    """);
            assertSqlMatchesLegacy("SELECT sum(a * b) sp, avg(a * b) ap, sum(a + b) ss FROM big_dec");
            assertSqlMatchesLegacy("SELECT k, sum(a * b) sp, avg(a * b) ap, sum(-a) sn, sum(abs(a)) sa FROM big_dec GROUP BY k ORDER BY k");
            assertSqlMatchesLegacy("SELECT k, sum(a * b) sp, min(a * b) mn FROM big_dec GROUP BY k ORDER BY k");
        });
    }

    private void assertSqlMatchesLegacy(String sql) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(engine, sqlExecutionContext, sql, expected);
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            // Run twice to exercise kept-operator reuse alongside first-run execution.
            for (int run = 0; run < 2; run++) {
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory.getMetadata(), cursor, actual);
                }
                TestUtils.assertEquals(sql + " (run " + run + ")", expected, actual);
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertDecimals(DecimalTest test) throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final StringBuilder ddl = new StringBuilder("CREATE TABLE t (id INT, flag BOOLEAN, places INT, d DOUBLE, f FLOAT, a_date DATE, a_ts TIMESTAMP, a_nano TIMESTAMP_NS");
            final StringBuilder names = new StringBuilder("id, flag, places, d, f, a_date, a_ts, a_nano");
            for (String side : new String[]{"a", "b"}) {
                for (int[] type : DECIMALS) {
                    names.append(", ").append(column(side, type));
                    ddl.append(", ").append(column(side, type)).append(" DECIMAL(").append(type[0]).append(',').append(type[1]).append(')');
                }
                for (String integer : INTEGERS) {
                    names.append(", ").append(side).append("_i").append(integer.toLowerCase());
                    ddl.append(", ").append(side).append("_i").append(integer.toLowerCase()).append(' ').append(integer);
                }
            }
            execute(ddl.append(')').toString());
            try (TableWriter writer = getWriter("t")) {
                for (int i = 0; i < ROWS; i++) {
                    final TableWriter.Row row = writer.newRow();
                    int column = 0;
                    row.putInt(column++, i);
                    row.putBool(column++, rnd.nextInt(3) == 0);
                    row.putInt(column++, rnd.nextInt(20) == 0 ? Numbers.INT_NULL : rnd.nextInt(20) == 0 ? rnd.nextInt() : rnd.nextInt(100) - 50);
                    row.putDouble(column++, floating(rnd));
                    row.putFloat(column++, (float) floating(rnd));
                    row.putDate(column++, integer(rnd, 64));
                    row.putTimestamp(column++, integer(rnd, 64));
                    row.putTimestamp(column++, integer(rnd, 64));
                    for (int side = 0; side < 2; side++) {
                        for (int[] type : DECIMALS) {
                            row.putDecimal(column++, decimal(rnd, type[0], type[1]));
                        }
                        row.putByte(column++, (byte) integer(rnd, 8));
                        row.putShort(column++, (short) integer(rnd, 16));
                        row.putInt(column++, (int) integer(rnd, 32));
                        row.putLong(column++, integer(rnd, 64));
                    }
                    row.append();
                }
                writer.commit();
            }
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, names.toString(), "t").keyed("id");
            test.run(rnd, t);
            LOG.info().$("decimals [compared=").$safe(t.toString()).I$();
            // most expressions must compile for the test to compare them
            Assert.assertTrue(t.toString(), t.expressionCount() > 5 * t.uncompiled().size());
            Assert.assertTrue(t.toString(), t.failureCount() > 0);
        });
    }

    private static void compareCasts(NativeExpressionComparison t, String column, String[] targets) throws Exception {
        final String[] expressions = new String[targets.length];
        for (int i = 0; i < targets.length; i++) {
            expressions[i] = column + "::" + targets[i];
        }
        t.compare(expressions);
    }

    @FunctionalInterface
    private interface DecimalTest {
        void run(Rnd rnd, NativeExpressionComparison t) throws Exception;
    }
}
