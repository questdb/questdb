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

import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.jit.JitUtil;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The filters that the JIT of legacy compiles and the batch engine evaluates in Rust keep the same rows: a comparison of
 * each type with each operator and with values around the edges of the type, lists of values, tests for NULL, arithmetic,
 * and conjunctions and disjunctions. Arithmetic on two types computes the same values.
 */
public class FilterMatchesLegacyTest extends AbstractCairoTest {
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
            final ObjList<String> expressions = new ObjList<>();
            for (String[] pair : new String[][]{{"l", "i"}, {"l", "s"}, {"d", "i"}, {"d", "l"}, {"d", "f"}, {"d", "s"}, {"f", "i"}}) {
                for (String operator : new String[]{" + ", " - ", " * ", " / "}) {
                    expressions.add(pair[0] + operator + pair[1]);
                    expressions.add(pair[1] + operator + pair[0]);
                }
            }
            for (String divisor : new String[]{"0", "1", "-1", "2", "-2", "7", "-7", "1_024", "4_611_686_018_427_387_904"}) {
                expressions.add("l / " + divisor);
                expressions.add("l % " + divisor);
                expressions.add("(l * 1_000_003) / " + divisor);
            }
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final String expression = expressions.getQuick(i);
                final String select = "SELECT x, " + expression + " value FROM t";
                TestUtils.assertEquals(expression, print(select, QueryEngine.LEGACY), print(select, QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testFiltersKeepTheRowsOfLegacy() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue(JitUtil.isJitSupported());
            createTable();
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            bindVariableService.setLong(1, 3);
            bindVariableService.setDouble(2, 0.1);
            bindVariableService.setTimestamp(3, 700);
            bindVariableService.setStr(4, "b");
            final ObjList<String> predicates = new ObjList<>(PREDICATES);
            for (String[] comparison : COMPARISONS) {
                for (int i = 1; i < comparison.length; i++) {
                    for (String operator : OPERATORS) {
                        predicates.add(comparison[0] + ' ' + operator + ' ' + comparison[i]);
                        predicates.add(comparison[i] + ' ' + operator + ' ' + comparison[0]);
                    }
                }
            }
            final StringSink failures = new StringSink();
            int compiled = 0;
            for (int i = 0, n = predicates.size(); i < n; i++) {
                final String predicate = predicates.getQuick(i);
                final String expected = rows(predicate, QueryEngine.LEGACY, SqlJitMode.JIT_MODE_DISABLED);
                TestUtils.assertContains(predicate, expected, "x\n");
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                // Measure legacy JIT filter compilation rate explicitly on QueryEngine.LEGACY
                final int[] compiledDelta = {0};
                withQueryEngine(QueryEngine.LEGACY, () -> {
                    try (RecordCursorFactory factory = select("SELECT x FROM t WHERE " + predicate)) {
                        compiledDelta[0] = factory.usesCompiledFilter() ? 1 : 0;
                    }
                });
                compiled += compiledDelta[0];
                if (!expected.equals(rows(predicate, QueryEngine.LEGACY, SqlJitMode.JIT_MODE_ENABLED))) {
                    failures.put("jit: ").put(predicate).put('\n');
                }
                if (!expected.equals(rows(predicate, QueryEngine.BATCH, SqlJitMode.JIT_MODE_ENABLED))) {
                    failures.put("batch: ").put(predicate).put('\n');
                }
            }
            TestUtils.assertEquals("", failures);
            // the rest are comparisons with a value outside of the range of the column's type, or with a NULL of BYTE,
            // SHORT and CHAR, and the like
            Assert.assertTrue("compiled " + compiled + " of " + predicates.size(), compiled > predicates.size() * 9 / 10);
        });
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

    private static String print(String sql, QueryEngine queryEngine) throws SqlException {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try {
            final StringSink rows = new StringSink();
            printSql(sql, rows);
            return rows.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static String rows(String predicate, QueryEngine queryEngine, int jitMode) throws SqlException {
        sqlExecutionContext.setJitMode(jitMode);
        return print("SELECT x FROM t WHERE " + predicate, queryEngine);
    }
}
