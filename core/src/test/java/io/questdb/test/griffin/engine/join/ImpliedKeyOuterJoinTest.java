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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.MutationStep;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntPredicate;

public class ImpliedKeyOuterJoinTest extends AbstractCairoTest {

    @Test
    public void testAllColumnTypesLightAndFullFat() throws Exception {
        // Exercises every ColumnType accepted by SqlOptimiser.isDerivedOuterJoinKeyEligible() and
        // HashOuterJoinFilteredLightRecordCursorFactory.isNullKey(), across LEFT, RIGHT, and FULL
        // outer joins in both light and full-fat execution modes.
        //
        // Every type populates:
        //   a: (x=1, w=val1), (x=10, w=nullOrSentinel), (x=0, w=nullOrSentinel)
        //   b: (x=2, k=val1, u=0), (x=2, k=nullOrSentinel, u=5), (x=0, k=nullOrSentinel, u=20)
        //   c: (k=val1), (k=nullOrSentinel)
        //
        // Under correlated ON a.x > b.u:
        //   - LEFT:
        //       a=(1, val1) matches b=(2, val1, 0) [1>0] -> (1, 2)
        //       a=(10, null) matches b=(2, null, 5) [10>5] -> (10, 2)
        //       a=(0, null) matches NO b row (0 > 0,5,20 all false) -> NULL-extended -> (0, null)
        //   - RIGHT:
        //       matched: (1, 2), (10, 2)
        //       b=(0, null, 20) matches NO a row (1,10,0 > 20 all false) -> NULL-extended -> (null, 0)
        //   - FULL:
        //       matched: (1, 2), (10, 2)
        //       unmatched master: (0, null)
        //       unmatched slave: (null, 0)
        final String[][] typeSpecs = {
                {"BOOLEAN", "true", "false"},
                {"BYTE", "1::BYTE", "0::BYTE"},
                {"SHORT", "1::SHORT", "0::SHORT"},
                {"CHAR", "'a'", "0::CHAR"},
                {"INT", "1", "null"},
                {"LONG", "1L", "null"},
                {"DATE", "'2025-01-01T00:00:00.000Z'::DATE", "null"},
                {"TIMESTAMP", "'2025-01-01T00:00:00.000001Z'::TIMESTAMP", "null"},
                {"TIMESTAMP_NS", "'2025-01-01T00:00:00.000000001Z'::TIMESTAMP_NS", "null"},
                {"FLOAT", "1.5f", "null"},
                {"DOUBLE", "1.5", "null"},
                {"SYMBOL", "'alpha'", "null"},
                {"STRING", "'β-🚀'", "null"},
                {"VARCHAR", "'β-🚀'", "null"},
                {"UUID", "'123e4567-e89b-12d3-a456-426614174000'::UUID", "null"},
                {"IPv4", "'10.0.0.1'::IPv4", "null"},
                {"LONG128", "to_long128(1L, 2L)", "null"},
                {"LONG256", "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20", "null"},
                {"GEOHASH(1c)", "#u", "null"},
                {"GEOHASH(3c)", "#u33", "null"},
                {"GEOHASH(4c)", "#u33d", "null"},
                {"GEOHASH(8c)", "#u33dc1r0", "null"},
                {"DECIMAL(2, 1)", "1.5m", "null"},
                {"DECIMAL(4, 2)", "12.34m", "null"},
                {"DECIMAL(9, 2)", "123456.78m", "null"},
                {"DECIMAL(18, 2)", "123456789012.34m", "null"},
                {"DECIMAL(38, 2)", "123456789012345678901234.56m", "null"},
                {"DECIMAL(50, 2)", "1234567890123456789012345678901234567890.56m", "null"},
        };

        final String expectedLeft = """
                ax\tbx
                0\tnull
                1\t2
                10\t2
                """;
        final String expectedRight = """
                ax\tbx
                null\t0
                1\t2
                10\t2
                """;
        final String expectedFull = """
                ax\tbx
                null\t0
                0\tnull
                1\t2
                10\t2
                """;

        assertMemoryLeak(() -> {
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";
                for (String[] spec : typeSpecs) {
                    final String type = spec[0];
                    final String v1 = spec[1];
                    final String vNull = spec[2];
                    execute("DROP TABLE IF EXISTS ta");
                    execute("DROP TABLE IF EXISTS tb");
                    execute("DROP TABLE IF EXISTS tc");
                    execute("CREATE TABLE ta (x INT, w " + type + ")");
                    execute("INSERT INTO ta VALUES (1, " + v1 + "), (10, " + vNull + "), (0, " + vNull + ")");
                    execute("CREATE TABLE tb (x INT, k " + type + ", u INT)");
                    execute("INSERT INTO tb VALUES (2, " + v1 + ", 0), (2, " + vNull + ", 5), (0, " + vNull + ", 20)");
                    execute("CREATE TABLE tc (k " + type + ")");
                    execute("INSERT INTO tc VALUES (" + v1 + "), (" + vNull + ")");

                    assertQuery("SELECT ta.x ax, tb.x bx FROM ta LEFT JOIN tb ON ta.x > tb.u JOIN tc ON ta.w = tc.k AND tb.k = tc.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns(expectedLeft);

                    assertQuery("SELECT ta.x ax, tb.x bx FROM ta RIGHT JOIN tb ON ta.x > tb.u JOIN tc ON ta.w = tc.k AND tb.k = tc.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns(expectedRight);

                    assertQuery("SELECT ta.x ax, tb.x bx FROM ta FULL JOIN tb ON ta.x > tb.u JOIN tc ON ta.w = tc.k AND tb.k = tc.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Full Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns(expectedFull);
                }
            }
        });
    }

    @Test
    public void testBindVariablesAndCompiledQueryReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT)");
            execute("INSERT INTO a VALUES (1, 1), (5, null), (10, null)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("INSERT INTO b VALUES (2, 1, 0), (3, null, 6), (0, null, 20)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (null)");

            final String[][] queries = {
                    // slave-only bind variable
                    {
                            "SELECT a.x ax, b.x bx FROM a FULL JOIN b ON b.x > $1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2",
                            // $1 = 1 -> b=(2,1,0) and b=(3,null,6) pass; b=(0,null,20) fails -> unmatched slave (null, 0)
                            "ax\tbx\nnull\t0\n1\t2\n5\t3\n10\t3\n",
                            // $1 = 10 -> no b passes -> all NULL-key master and NULL-key slave emit NULL-extended
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                            // $1 = NULL -> b.x > NULL is false for all rows
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                    },
                    // master-only bind variable
                    {
                            "SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > $1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2",
                            // $1 = 6 -> only a=(10, null) passes; a=(5, null) unmatched master; all b rows match a=(10, null)
                            "ax\tbx\n5\tnull\n10\t0\n10\t3\n",
                            // $1 = 100 -> no a passes -> a=(5,null), (10,null) unmatched master; b=(0,null), (3,null) unmatched slave
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                            // $1 = NULL -> false for all rows
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                    },
                    // correlated bind variable
                    {
                            "SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u + $1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2",
                            // $1 = 0 -> a=(1,1) matches b=(2,1,0); a=(5,null) matches b=(2,1,0) so NOT NULL-extended; a=(10,null) matches b=(3,null,6); b=(0,null,20) unmatched
                            "ax\tbx\nnull\t0\n1\t2\n10\t3\n",
                            // $1 = 10 -> a.x > b.u + 10 false for all -> a=(5,null),(10,null) and b=(0,null),(3,null) unmatched
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                            // $1 = NULL -> false for all
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                    },
                    // bind-only ON clause
                    {
                            "SELECT a.x ax, b.x bx FROM a FULL JOIN b ON $1 > 0 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2",
                            // $1 = 1 -> true for all pairs
                            "ax\tbx\n1\t2\n5\t0\n5\t3\n10\t0\n10\t3\n",
                            // $1 = -1 -> false for all pairs
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                            // $1 = NULL -> false for all pairs
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                    },
            };

            final int[][] bindArgs = {
                    {1, 10, Numbers.INT_NULL},
                    {6, 100, Numbers.INT_NULL},
                    {0, 10, Numbers.INT_NULL},
                    {1, -1, Numbers.INT_NULL},
            };

            try {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q][0];
                    final int[] args = bindArgs[q];

                    bindVariableService.clear();
                    bindVariableService.setInt(0, args[0]);
                    assertQuery(sql)
                            .noLeakCheck()
                            .assertsPlanContaining("impliedKey: true");

                    final ObjList<BindVarTuple> bindCases = new ObjList<>(3);
                    for (int run = 0; run < 3; run++) {
                        final int bindValue = args[run];
                        bindCases.add(BindVarTuple.ok("q=" + q + " run=" + run, queries[q][run + 1], s -> s.setInt(0, bindValue)));
                    }
                    assertQuery(sql)
                            .noLeakCheck()
                            .assertBinds(bindCases);

                    bindVariableService.clear();
                    bindVariableService.setInt(0, args[0]);
                    try (RecordCursorFactory factory = compile(sql, true)) {
                        assertPlanContains(factory, "impliedKey: true");
                        for (int run = 0; run < 3; run++) {
                            bindVariableService.clear();
                            bindVariableService.setInt(0, args[run]);
                            assertFactory(factory)
                                    .withContext(sqlExecutionContext)
                                    .expectSize()
                                    .returns(queries[q][run + 1]);
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testCharNumericWideningInequalityDoesNotPromoteKey() throws Exception {
        // CHAR strict inequality with numeric widening throws ImplicitCastException on '\0' rather than
        // returning false, so it must not be treated as null-rejecting to promote an implied outer-join key.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x INT, ch CHAR, s VARCHAR, ts TIMESTAMP)");
            execute("INSERT INTO a VALUES (NULL, 1, '1', '1', '2024-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE b (k INT, x INT, id INT, ch CHAR)");
            execute("INSERT INTO b VALUES (2, 1, 1, '1')");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (NULL)");

            bindVariableService.clear();
            bindVariableService.setStr(0, "10");
            for (String sql : new String[]{
                    "SELECT a.k, b.ch, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.ch < 9",
                    "SELECT a.k, b.ch, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE coalesce(b.ch, b.ch) < 9",
                    "SELECT a.k, b.ch, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.ch < a.x + 9",
                    "SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < a.ch",
                    "SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < coalesce(a.ch, a.ch)",
                    "SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < a.s::char",
                    "SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < concat(a.x, '0')",
                    "SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < to_str(a.ts, 'yyyy')",
                    "SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < (a.x + a.s)",
                    "SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < $1"
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("condition: b.x=a.x")
                        .withPlanNotContaining("condition: b.k=a.k")
                        .returns("k\t" + (sql.contains("b.id") ? "id" : "ch") + "\tk1\n");
            }

            // Safe non-throwing cross-table function (length(a.s) returns INT) still promotes b.k = a.k
            assertQuery("SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < length(a.s)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("condition: b.k=a.k and b.x=a.x")
                    .returns("k\tid\tk1\n");
        });
    }

    @Test
    public void testComputedSymbolKeyAndStaticSymbolKey() throws Exception {
        // Stored SYMBOL columns use symbolKeyJoin (SymbolTranslatingRecord); computed SymbolFunction
        // columns do not support static symbol tables and fall back to string-key hashing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w SYMBOL)");
            execute("INSERT INTO a VALUES (1, 's1'), (10, null), (0, null)");
            execute("CREATE TABLE b (x INT, k SYMBOL, u INT)");
            execute("INSERT INTO b VALUES (2, 's1', 0), (2, null, 5), (0, null, 20)");
            execute("CREATE TABLE c (k SYMBOL)");
            execute("INSERT INTO c VALUES ('s1'), (null)");

            final String expected = """
                    ax\tbx
                    null\t0
                    0\tnull
                    1\t2
                    10\t2
                    """;

            for (boolean isFullFat : new boolean[]{false, true}) {
                // Static symbol table path (symbolKeyJoin: true)
                assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true", "symbolKeyJoin: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns(expected);

                // Non-static symbol table path via UNION ALL (no symbolKeyJoin, still known SYMBOL type)
                assertQuery("""
                        SELECT a.x ax, b.x bx
                        FROM (SELECT x, w FROM a UNION ALL SELECT x, w FROM a WHERE false) a
                        FULL JOIN (SELECT x, k, u FROM b UNION ALL SELECT x, k, u FROM b WHERE false) b ON a.x > b.u
                        JOIN c ON a.w = c.k AND b.k = c.k
                        ORDER BY 1, 2
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .withPlanNotContaining("Nested Loop", "symbolKeyJoin")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testDerivedKeysDoubleFloatDecimalNullRejectedAndImplied() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Null-rejected RIGHT/FULL and non-null-rejected LEFT/RIGHT/FULL joins keyed through
            //    a later INNER join on DOUBLE, FLOAT, and identical DECIMAL widths (64/128/256):
            //    all hash-join and preserve exact NULL-extension semantics (no phantom NULL rows).
            final String[][] typeSpecs = {
                    {"DOUBLE", "1.5", "2.5"},
                    {"FLOAT", "1.5f", "2.5f"},
                    {"DECIMAL(18, 2)", "12.34m", "56.78m"},
                    {"DECIMAL(38, 2)", "1234567890123456789012.34m", "9876543210987654321098.76m"},
                    {"DECIMAL(50, 2)", "12345678901234567890123456789012345678.34m", "98765432109876543210987654321098765432.76m"},
            };

            for (String[] spec : typeSpecs) {
                final String type = spec[0];
                final String v1 = spec[1];
                final String v2 = spec[2];
                execute("DROP TABLE IF EXISTS a");
                execute("DROP TABLE IF EXISTS b");
                execute("DROP TABLE IF EXISTS c");
                execute("CREATE TABLE a (x INT, w " + type + ")");
                // a=(5, v1) matches b=(2, v1); a=(1, null) matches b=(2, v2) on b.x > 1 so it must
                // NOT emit a phantom NULL-extended row even though c has (null).
                execute("INSERT INTO a VALUES (5, " + v1 + "), (1, null), (-1, " + v2 + ")");
                execute("CREATE TABLE b (x INT, k " + type + ")");
                execute("INSERT INTO b VALUES (2, " + v1 + "), (2, " + v2 + "), (0, null)");
                execute("CREATE TABLE c (k " + type + ")");
                execute("INSERT INTO c VALUES (" + v1 + "), (" + v2 + "), (null)");

                // Null-rejected RIGHT JOIN trigger: direct key emission + downgrade to INNER hash join.
                assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Hash Join Light")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\n5\t2\n");

                // Null-rejected FULL JOIN: direct key emission + downgrade to LEFT outer hash join.
                assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 AND b.x > 0 ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Hash Left Outer Join Light")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\n5\t2\n");

                // Non-null-rejected LEFT JOIN: implied-key hash join; a=(1, null) matches b on b.x > 1
                // so no phantom (1, null) row is emitted.
                assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\n-1\t2\n5\t2\n");

                // Non-null-rejected RIGHT JOIN: b=(0, null) fails b.x > 1 -> NULL-extended -> matches c=(null).
                assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\nnull\t0\n-1\t2\n5\t2\n");

                // Non-null-rejected FULL JOIN: includes unmatched NULL-key slave row (null, 0).
                assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\nnull\t0\n-1\t2\n5\t2\n");

                // Direct user-written WHERE on identical DECIMAL promotes to implied-key hash join
                // and supports toTop() + repeated execution (verifies cursor-local Decimal128/256 scratch).
                if (type.startsWith("DECIMAL")) {
                    final String whereSql = "SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 WHERE a.w = b.k ORDER BY 1, 2";
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        final String modeSuffix = isFullFat ? "" : " Light";
                        assertQuery(whereSql)
                                .noLeakCheck()
                                .fullFatJoins(isFullFat)
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                                .withPlanNotContaining("Nested Loop")
                                .returns("ax\tbx\n-1\t2\n5\t2\n");
                    }
                }
            }

            // 2. DOUBLE_TOLERANCE (1e-10) distinction between user-written WHERE and INNER-derived keys:
            //    user-written WHERE a.w = b.k stays Nested Loop and matches 1.0 vs 1.0 + 5e-11;
            //    INNER-derived JOIN c ON a.w = c.k AND b.k = c.k hashes by exact bits in both directions.
            execute("DROP TABLE IF EXISTS a");
            execute("DROP TABLE IF EXISTS b");
            execute("DROP TABLE IF EXISTS c");
            execute("CREATE TABLE a (x INT, w DOUBLE, wf FLOAT)");
            execute("INSERT INTO a VALUES (5, 1.00000000005, 1e-12f)");
            execute("CREATE TABLE b (x INT, k DOUBLE, kf FLOAT)");
            execute("INSERT INTO b VALUES (2, 1.0, 0.0f)");
            execute("CREATE TABLE c (k DOUBLE, kf FLOAT)");
            execute("INSERT INTO c VALUES (1.0, 0.0f)");

            assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 WHERE a.w = b.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("ax\tbx\n5\t2\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 WHERE a.wf = b.kf ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("ax\tbx\n5\t2\n");

            assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbx\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbx\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.wf = c.kf AND b.kf = c.kf ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbx\n");

            // 3. Unsupported mixed pairs (INT/LONG, different DECIMAL precision/scale) and non-implied
            //    types (DOUBLE[]) stay Nested Loop and do not fail with join column type mismatch.
            final String[][] unsupportedTypes = {
                    {"INT", "LONG", "LONG", "1", "1L", "1L"},
                    {"DECIMAL(10, 2)", "DECIMAL(18, 2)", "DECIMAL(18, 2)", "1.50m", "1.50m", "1.50m"},
                    {"DECIMAL(10, 2)", "DECIMAL(10, 4)", "DECIMAL(10, 4)", "1.50m", "1.5000m", "1.5000m"},
                    {"DOUBLE[]", "DOUBLE[]", "DOUBLE[]", "ARRAY[1.0, 2.0]", "ARRAY[1.0, 2.0]", "ARRAY[1.0, 2.0]"},
            };
            for (String[] cfg : unsupportedTypes) {
                execute("DROP TABLE IF EXISTS a");
                execute("DROP TABLE IF EXISTS b");
                execute("DROP TABLE IF EXISTS c");
                execute("CREATE TABLE a (x INT, w " + cfg[0] + ")");
                execute("INSERT INTO a VALUES (5, " + cfg[3] + ")");
                execute("CREATE TABLE b (x INT, k " + cfg[1] + ")");
                execute("INSERT INTO b VALUES (2, " + cfg[4] + ")");
                execute("CREATE TABLE c (k " + cfg[2] + ")");
                execute("INSERT INTO c VALUES (" + cfg[5] + ")");

                assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Nested Loop Right Join")
                        .withPlanNotContaining("impliedKey")
                        .returns("ax\tbx\n5\t2\n");
                assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Nested Loop Left Join")
                        .withPlanNotContaining("impliedKey")
                        .returns("ax\tbx\n5\t2\n");
            }
        });
    }

    @Test
    public void testDerivedKeysMixedStringFamilyLightAndFullFat() throws Exception {
        final String[][] mixedConfigs = {
                {"SYMBOL", "STRING", "STRING"},
                {"SYMBOL", "VARCHAR", "VARCHAR"},
                {"STRING", "VARCHAR", "VARCHAR"},
                {"SYMBOL", "STRING", "VARCHAR"},
                {"VARCHAR", "SYMBOL", "SYMBOL"},
        };

        assertMemoryLeak(() -> {
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";
                for (String[] cfg : mixedConfigs) {
                    execute("DROP TABLE IF EXISTS a");
                    execute("DROP TABLE IF EXISTS b");
                    execute("DROP TABLE IF EXISTS c");
                    execute("CREATE TABLE a (x INT, w " + cfg[0] + ")");
                    execute("INSERT INTO a VALUES (1, 'β-🚀'), (2, ''), (10, null), (0, null)");
                    execute("CREATE TABLE b (x INT, k " + cfg[1] + ", u INT)");
                    execute("INSERT INTO b VALUES (2, 'β-🚀', 0), (3, '', 0), (2, null, 5), (0, null, 20)");
                    execute("CREATE TABLE c (k " + cfg[2] + ")");
                    execute("INSERT INTO c VALUES ('β-🚀'), (''), (null)");

                    // Null-rejected RIGHT JOIN -> direct key emission + INNER hash join.
                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Join" + modeSuffix)
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n1\t2\n2\t3\n10\t2\n");

                    // Non-null-rejected LEFT, RIGHT, FULL -> implied-key hash outer join.
                    assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n0\tnull\n1\t2\n2\t3\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\nnull\t0\n1\t2\n2\t3\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Full Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\nnull\t0\n0\tnull\n1\t2\n2\t3\n10\t2\n");
                }
            }
        });
    }

    @Test
    public void testDerivedKeysMixedTimestampPrecisionAndOutOfRange() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] tsConfigs = {
                    {"TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMP_NS"},
                    {"TIMESTAMP_NS", "TIMESTAMP", "TIMESTAMP"},
            };

            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";
                for (String[] cfg : tsConfigs) {
                    final boolean isAMicro = cfg[0].equals("TIMESTAMP");
                    final String aVal1 = isAMicro ? "1::TIMESTAMP" : "1_000::TIMESTAMP_NS";
                    final String aValExtra = isAMicro
                            ? "'2500-01-01T00:00:00.000000Z'::TIMESTAMP"
                            : "1_500::TIMESTAMP_NS";
                    final String bVal1 = isAMicro ? "1_000::TIMESTAMP_NS" : "1::TIMESTAMP";
                    final String bValExtra = isAMicro
                            ? "1_500::TIMESTAMP_NS"
                            : "'9999-12-31T00:00:00.000000Z'::TIMESTAMP";
                    final String cVal1 = cfg[2].equals("TIMESTAMP") ? "1::TIMESTAMP" : "1_000::TIMESTAMP_NS";

                    execute("DROP TABLE IF EXISTS a");
                    execute("DROP TABLE IF EXISTS b");
                    execute("DROP TABLE IF EXISTS c");
                    execute("DROP TABLE IF EXISTS d");
                    execute("CREATE TABLE a (x INT, w " + cfg[0] + ", ts TIMESTAMP) TIMESTAMP(ts)");
                    execute("INSERT INTO a VALUES "
                            + "(1, " + aVal1 + ", '2025-01-01T00:01:00Z'), "
                            + "(5, " + aValExtra + ", '2025-01-01T00:02:00Z'), "
                            + "(10, null, '2025-01-01T00:03:00Z'), "
                            + "(0, null, '2025-01-01T00:04:00Z')");
                    execute("CREATE TABLE b (x INT, k " + cfg[1] + ", u INT, ts TIMESTAMP) TIMESTAMP(ts)");
                    execute("INSERT INTO b VALUES "
                            + "(2, " + bVal1 + ", 0, '2025-01-01T00:01:00Z'), "
                            + "(3, " + bValExtra + ", 0, '2025-01-01T00:02:00Z'), "
                            + "(2, null, 5, '2025-01-01T00:03:00Z'), "
                            + "(0, null, 20, '2025-01-01T00:04:00Z')");
                    execute("CREATE TABLE c (k " + cfg[2] + ")");
                    execute("INSERT INTO c VALUES (" + cVal1 + "), (null)");
                    execute("CREATE TABLE d (y INT, ts TIMESTAMP) TIMESTAMP(ts)");
                    execute("INSERT INTO d VALUES (100, '2025-01-01T00:01:00Z'), (200, '2025-01-01T00:03:00Z')");

                    // 1. Null-rejected RIGHT JOIN -> hash join, succeeds on out-of-range TIMESTAMP.
                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Join" + modeSuffix)
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n1\t2\n10\t2\n");

                    // 2. Non-null-rejected LEFT, RIGHT, FULL -> implied-key hash join, succeeds on out-of-range TIMESTAMP.
                    assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n0\tnull\n1\t2\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\nnull\t0\n1\t2\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("Hash Full Outer Join" + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\nnull\t0\n0\tnull\n1\t2\n10\t2\n");

                    if (!isFullFat && isAMicro) {
                        // 3. Downstream ASOF JOIN blocks RIGHT outer key promotion: fallback filter uses
                        //    __timestamp_key_eq and does not throw ImplicitCastException on 2500-01-01.
                        assertQuery("SELECT a.x ax, b.x bx, d.y dy FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ASOF JOIN d ORDER BY 1, 2, 3")
                                .noLeakCheck()
                                .withPlanContaining("Nested Loop Right Join", "__timestamp_key_eq")
                                .returns("ax\tbx\tdy\nnull\t0\tnull\n0\t2\t200\n1\t2\t100\n10\t2\t200\n");

                        // 4. Transitive constant filter on out-of-range TIMESTAMP must not be pushed
                        //    as `=` onto TIMESTAMP_NS slave and crash. Test both cast (`::TIMESTAMP`,
                        //    parsed as FUNCTION) and uncast string literal (parsed as CONSTANT, which
                        //    analyseEquals() registers behind RIGHT JOIN and routes into
                        //    addTransitiveFilters()).
                        assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 AND a.w = '2500-01-01T00:00:00.000000Z'::TIMESTAMP ORDER BY 1, 2")
                                .noLeakCheck()
                                .withPlanNotContaining("Nested Loop", "filter: 2500-01-01T00:00:00.000000Z=k", "filter: k=2500-01-01T00:00:00.000000Z")
                                .returns("ax\tbx\n");
                        assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 AND a.w = '2500-01-01T00:00:00.000000Z' ORDER BY 1, 2")
                                .noLeakCheck()
                                .withPlanNotContaining("Nested Loop", "filter: 2500-01-01T00:00:00.000000Z=k", "filter: k=2500-01-01T00:00:00.000000Z")
                                .returns("ax\tbx\n");

                        // 5. Same-table merge onto a null-rejected outer join that already has a key on
                        //    the other timestamp precision uses __timestamp_key_eq (no crash on 2500-01-01).
                        execute("DROP TABLE IF EXISTS am");
                        execute("CREATE TABLE am (x INT, v TIMESTAMP, w TIMESTAMP_NS)");
                        execute("INSERT INTO am VALUES (5, '2500-01-01T00:00:00.000000Z'::TIMESTAMP, 1_000::TIMESTAMP_NS), (6, 1::TIMESTAMP, 1_000::TIMESTAMP_NS)");
                        assertQuery("SELECT am.x ax, b.x bx FROM am RIGHT JOIN b ON b.k = am.v JOIN c ON am.w = c.k AND b.k = c.k WHERE am.x > 0 ORDER BY 1, 2")
                                .noLeakCheck()
                                .withPlanNotContaining("Nested Loop")
                                .returns("ax\tbx\n6\t2\n");

                        // 6. User-written WHERE a.w = b.k stays Nested Loop and preserves ImplicitCastException
                        //    on out-of-range TIMESTAMP.
                        final String userWhereSql = "SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 WHERE a.w = b.k";
                        assertQuery(userWhereSql)
                                .noLeakCheck()
                                .assertsPlanContaining("Nested Loop Left Join");
                        assertQuery(userWhereSql)
                                .noLeakCheck()
                                .assertsPlanNotContaining("impliedKey");
                        assertQuery(userWhereSql)
                                .noLeakCheck()
                                .failsWith("inconvertible value");
                    }
                }
            }
        });
    }

    @Test
    public void testDirectWhereImpliedKeyAndOperandOrder() throws Exception {
        // Tests direct WHERE a.w = b.k and reversed WHERE b.k = a.w without a third table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT)");
            execute("INSERT INTO a VALUES (1, 1), (10, null), (0, null)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("INSERT INTO b VALUES (2, 1, 0), (3, null, 5), (0, null, 20)");

            final String expected = """
                    ax\tbx
                    null\t0
                    0\tnull
                    1\t2
                    10\t3
                    """;

            for (String pred : new String[]{"a.w = b.k", "b.k = a.w"}) {
                assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u WHERE " + pred + " ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testEmptyTablesAllNullKeysAndFactoryReuseAfterDml() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (null)");

            final String leftSql = "SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2";
            final String rightSql = "SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2";
            final String fullSql = "SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2";

            // Light mode: verify plan and reuse a single held factory across all empty/populated/all-NULL DML phases.
            final String[][] lightSpecs = {
                    {leftSql, "ax\tbx\n", "ax\tbx\n2\tnull\n3\tnull\n", "ax\tbx\n1\tnull\n10\tnull\n", "ax\tbx\n1\tnull\n10\t2\n"},
                    {rightSql, "ax\tbx\nnull\t3\nnull\t4\n", "ax\tbx\n", "ax\tbx\n", "ax\tbx\nnull\t3\n10\t2\n"},
                    {fullSql, "ax\tbx\nnull\t3\nnull\t4\n", "ax\tbx\n2\tnull\n3\tnull\n", "ax\tbx\n1\tnull\n10\tnull\n", "ax\tbx\nnull\t3\n1\tnull\n10\t2\n"},
            };
            for (String[] spec : lightSpecs) {
                execute("TRUNCATE TABLE a");
                execute("TRUNCATE TABLE b");
                assertQuery(spec[0])
                        .noLeakCheck()
                        .withPlanContaining("impliedKey: true")
                        .returns("ax\tbx\n");
                assertQuery(spec[0])
                        .noLeakCheck()
                        .mutateStepwise(mutationSteps(
                                // 1. Both empty (exercises isKnownEmpty on LEFT and empty map/master on RIGHT/FULL)
                                MutationStep.of("TRUNCATE TABLE a", "ax\tbx\n"),
                                // 2. Empty master, non-empty slave (exercises !hasAnyMasterRow in Phase 3)
                                MutationStep.of("INSERT INTO b VALUES (2, 1, 0), (3, null, 5), (4, null, 10)", spec[1]),
                                // 3. Non-empty master, empty slave (exercises isSlaveEmpty in hasAnySlaveMatchForCurrentMaster)
                                MutationStep.of("TRUNCATE TABLE b", "ax\tbx\n"),
                                MutationStep.of("INSERT INTO a VALUES (1, 1), (2, null), (3, null)", spec[2]),
                                // 4. All-NULL keys on both sides
                                MutationStep.of("TRUNCATE TABLE a", "ax\tbx\n"),
                                MutationStep.of("INSERT INTO a VALUES (1, null), (10, null)", spec[3]),
                                MutationStep.of("INSERT INTO b VALUES (2, null, 5), (3, null, 20)", spec[4])
                        ));
            }

            // Full-fat mode: reuse held full-fat factories across the same DML phases.
            execute("TRUNCATE TABLE a");
            execute("TRUNCATE TABLE b");
            try (
                    RecordCursorFactory leftFactory = compile(leftSql, true);
                    RecordCursorFactory rightFactory = compile(rightSql, true);
                    RecordCursorFactory fullFactory = compile(fullSql, true)
            ) {
                assertPlanContains(leftFactory, "impliedKey: true");
                assertPlanContains(rightFactory, "impliedKey: true");
                assertPlanContains(fullFactory, "impliedKey: true");

                // 1. Both empty
                assertFactory(leftFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n");

                // 2. Empty master, non-empty slave
                execute("INSERT INTO b VALUES (2, 1, 0), (3, null, 5), (4, null, 10)");
                assertFactory(leftFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\nnull\t4\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\nnull\t4\n");

                // 3. Non-empty master, empty slave
                execute("TRUNCATE TABLE b");
                execute("INSERT INTO a VALUES (1, 1), (2, null), (3, null)");
                assertFactory(leftFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n2\tnull\n3\tnull\n");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n2\tnull\n3\tnull\n");

                // 4. All-NULL keys on both sides
                execute("TRUNCATE TABLE a");
                execute("INSERT INTO a VALUES (1, null), (10, null)");
                execute("INSERT INTO b VALUES (2, null, 5), (3, null, 20)");
                assertFactory(leftFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n1\tnull\n10\t2\n");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\n10\t2\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\n1\tnull\n10\t2\n");

                execute("TRUNCATE TABLE a");
                execute("TRUNCATE TABLE b");
            }
        });
    }

    @Test
    public void testGroupByOverImpliedKeyOuterJoinDoesNotFuse() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue(sqlExecutionContext.isParallelHashJoinGroupByEnabled());
            execute("CREATE TABLE a (w INT)");
            execute("INSERT INTO a VALUES (null), (null), (null), (null), (1), (7)");
            execute("CREATE TABLE b (k INT, u INT)");
            execute("INSERT INTO b VALUES (1, 2), (7, 3)");

            // No row of b passes b.u > 4, so every row of a is NULL-extended and WHERE a.w = b.k
            // keeps only the 4 NULL rows. A fused outer join would emit all 6 rows of a.
            assertQuery("SELECT count() FROM a LEFT JOIN b ON b.u > 4 WHERE a.w = b.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            count
                            4
                            """);

            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            null\t4
                            """);

            // Wrapped pure projection subquery above the join.
            assertQuery("""
                    SELECT w, count()
                    FROM (SELECT a.w FROM a LEFT JOIN b ON b.u > 4 WHERE a.w = b.k)
                    GROUP BY w
                    ORDER BY w
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            null\t4
                            """);

            // RIGHT JOIN with |build| <= |probe| would otherwise qualify for fused GROUP BY.
            assertQuery("SELECT count() FROM b RIGHT JOIN a ON b.u > 4 WHERE b.k = a.w")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            count
                            4
                            """);

            assertQuery("SELECT a.w, count() FROM b RIGHT JOIN a ON b.u > 4 WHERE b.k = a.w GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            null\t4
                            """);

            // Constant ON (table-less, usedSources == 0): every row of a matches b on ON true, so
            // NULL rows are not NULL-extended and fail a.w = b.k.
            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b ON true WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            1\t1
                            7\t1
                            """);

            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b ON 1 = 1 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            1\t1
                            7\t1
                            """);

            // When b has an ON-matching row with non-matching key k=99, no row of a is NULL-extended.
            execute("CREATE TABLE b2 (k INT, u INT)");
            execute("INSERT INTO b2 VALUES (99, 10)");
            assertQuery("SELECT count() FROM a LEFT JOIN b2 b ON b.u > 4 WHERE a.w = b.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            count
                            0
                            """);

            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b2 b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("w\tcount\n");

            // Non-null probe rows still drop when b has only non-matching k=99.
            execute("CREATE TABLE a_nn (w INT)");
            execute("INSERT INTO a_nn VALUES (1), (7)");
            assertQuery("SELECT a.w, count() FROM a_nn a LEFT JOIN b2 b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("w\tcount\n");

            // When b has an ON-matching row with k=1, only a.w = 1 survives (both LEFT and RIGHT).
            execute("CREATE TABLE b3 (k INT, u INT)");
            execute("INSERT INTO b3 VALUES (1, 10)");
            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b3 b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            1\t1
                            """);

            assertQuery("SELECT a.w, count() FROM b3 b RIGHT JOIN a ON b.u > 4 WHERE b.k = a.w GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            1\t1
                            """);

            // Non-nullable 0-sentinel SHORT key.
            execute("CREATE TABLE a_s (w SHORT)");
            execute("INSERT INTO a_s VALUES (0), (0), (1), (7)");
            execute("CREATE TABLE b_s (k SHORT, u INT)");
            execute("INSERT INTO b_s VALUES (1, 2), (7, 3)");
            assertQuery("SELECT a.w, count() FROM a_s a LEFT JOIN b_s b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            0\t2
                            """);
        });
    }

    @Test
    public void testGuardsStayingNestedLoop() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT, wd DOUBLE, wf FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a VALUES (5, 1, -0.0, -0.0f, '2025-01-01T00:01:00Z'), (7, 2, 0.0, 0.0f, '2025-01-01T00:02:00Z')");
            execute("CREATE TABLE b (x INT, k INT, kd DOUBLE, kf FLOAT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO b VALUES (2, 1, 0.0, 0.0f, 3, '2025-01-01T00:01:00Z'), (2, 2, -0.0, -0.0f, 4, '2025-01-01T00:02:00Z')");
            execute("CREATE TABLE c (k INT, kd DOUBLE, kf FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO c VALUES (1, 0.0, 0.0f, '2025-01-01T00:01:00Z'), (2, -0.0, -0.0f, '2025-01-01T00:02:00Z')");
            execute("CREATE TABLE d (y INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO d VALUES (1, 10, '2025-01-01T00:01:00Z'), (2, 20, '2025-01-01T00:02:00Z')");

            // User-written WHERE on DOUBLE keys: -0.0 = 0.0 and 1e-10 tolerance hold in filter but
            // not in raw-bit hash keys, so user-written WHERE stays a nested loop and returns all 4 pairs.
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u WHERE a.wd = b.kd ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu
                            5\t3
                            5\t4
                            7\t3
                            7\t4
                            """);

            // User-written WHERE on FLOAT keys: same -0.0 vs 0.0 and tolerance rule.
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u WHERE a.wf = b.kf ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu
                            5\t3
                            5\t4
                            7\t3
                            7\t4
                            """);

            // INNER-derived DOUBLE and FLOAT keys (both source keys on JOIN c already compare raw
            // IEEE-754 bits): promote to implied-key hash join and match hash-join semantics (-0.0 != 0.0).
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.wd = c.kd AND b.kd = c.kd ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbu
                            5\t4
                            7\t3
                            """);

            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.wf = c.kf AND b.kf = c.kf ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbu
                            5\t4
                            7\t3
                            """);

            // Function in WHERE equality (not bare column = column)
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u WHERE a.w + 0 = b.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu
                            5\t3
                            7\t4
                            """);

            // Same-table equality in WHERE (lhi == rhi)
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u WHERE a.w = a.w ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu
                            5\t3
                            5\t4
                            7\t3
                            7\t4
                            """);

            // SPLICE JOIN downstream blocks outer join key promotion so SPLICE can run right after a.
            assertQuery("SELECT a.x ax, b.u bu, d.v dv FROM a LEFT JOIN b ON a.x > b.u SPLICE JOIN d WHERE a.w = b.k ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join", "Splice Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu\tdv
                            5\t3\t10
                            7\t4\t20
                            """);

            // ASOF JOIN downstream of RIGHT JOIN blocks RIGHT JOIN key promotion
            assertQuery("SELECT a.x ax, b.u bu, d.v dv FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ASOF JOIN d ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Right Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu\tdv
                            5\t3\t10
                            7\t4\t20
                            """);
        });
    }

    @Test
    public void testJoinKeyFilterCompositeKeyAndInterveningOperators() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT, tag INT)");
            execute("INSERT INTO a VALUES (10, 1, 1), (0, null, 1), (0, null, 2), (8, null, 1)");
            execute("CREATE TABLE b (x INT, k INT, u INT, tag INT)");
            execute("INSERT INTO b VALUES (2, 1, 5, 1), (3, null, 100, 1), (4, null, 100, 2), (5, null, 9, 1)");
            execute("CREATE TABLE c (k INT, tag INT)");
            execute("INSERT INTO c VALUES (1, 1), (null, 1)");
            execute("CREATE TABLE d (z INT)");
            execute("INSERT INTO d VALUES (1), (2)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";

                // Composite key on c: (null, 1) exists in c while (null, 2) does not.
                // Per-row JoinKeyFilter probing must keep (0, null, 1) and drop (0, null, 2),
                // while still rejecting (8, null, 1) which matches b=(2, 1, 5, 1) on a.x > b.u.
                assertQuery("SELECT a.x ax, a.tag atag, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k AND a.tag = c.tag ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\tatag\tbx
                                0\t1\tnull
                                10\t1\t2
                                """);

                // Symmetric RIGHT JOIN with composite key reading slave column b.tag.
                assertQuery("SELECT a.x ax, b.x bx, b.tag btag FROM a RIGHT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k AND b.tag = c.tag ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\tbx\tbtag
                                null\t3\t1
                                10\t2\t1
                                """);

                // Intervening deterministic post-join filter and RuntimeConstGate between b and c.
                assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k AND a.tag = c.tag WHERE (b.u IS NULL OR b.u > 0) AND (SELECT count() > 0 FROM d) ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\tbx
                                0\tnull
                                10\t2
                                """);

                // Intervening LEFT JOIN d between b and c.
                assertQuery("SELECT a.x ax, b.x bx, d.z dz FROM a LEFT JOIN b ON a.x > b.u LEFT JOIN d ON d.z = a.tag JOIN c ON a.w = c.k AND b.k = c.k AND a.tag = c.tag ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\tbx\tdz
                                0\tnull\t1
                                10\t2\t1
                                """);

                // Intervening INNER JOIN d between b and c.
                assertQuery("SELECT a.x ax, b.x bx, d.z dz FROM a LEFT JOIN b ON a.x > b.u JOIN d ON d.z = a.tag JOIN c ON a.w = c.k AND b.k = c.k AND a.tag = c.tag ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\tbx\tdz
                                0\tnull\t1
                                10\t2\t1
                                """);

                // Intervening RIGHT JOIN d (master-nulling) clears tracking and preserves exact results.
                assertQuery("SELECT a.x ax, b.x bx, d.z dz FROM a LEFT JOIN b ON a.x > b.u RIGHT JOIN d ON d.z = a.tag JOIN c ON a.w = c.k AND b.k = c.k AND d.z = c.tag ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                ax\tbx\tdz
                                0\tnull\t1
                                10\t2\t1
                                """);
            }
        });
    }

    @Test
    public void testJoinKeyFilterPrunesNullExtensionAcrossDmlAndSpecialTypes() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Factory reuse across DML toggling NULL presence in c (LEFT, RIGHT, FULL; Light & Full-fat)
            execute("CREATE TABLE a (x INT, w INT)");
            execute("INSERT INTO a VALUES (10, 1), (0, null), (8, null)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("INSERT INTO b VALUES (2, 1, 5), (3, null, 100), (4, null, 9)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1)");

            final String leftIntSql = "SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2";
            final String rightIntSql = "SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2";
            final String fullIntSql = "SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2";

            // Light mode: Phase 1 (no NULL in c) -> Phase 2 (INSERT NULL) -> Phase 3 (remove NULL)
            final String[][] intSpecs = {
                    {leftIntSql, "ax\tbx\n0\tnull\n10\t2\n"},
                    {rightIntSql, "ax\tbx\nnull\t3\n10\t2\n"},
                    {fullIntSql, "ax\tbx\nnull\t3\n0\tnull\n10\t2\n"},
            };
            for (String[] spec : intSpecs) {
                execute("TRUNCATE TABLE c");
                assertQuery(spec[0])
                        .noLeakCheck()
                        .mutateStepwise(mutationSteps(
                                MutationStep.of("INSERT INTO c VALUES (1)", "ax\tbx\n10\t2\n"),
                                // INSERT NULL into c: emit true unmatched NULL rows without spurious rows for
                                // a=(8, null) [matches b=(2, 1, 5)] or b=(4, null, 9) [matches a=(10, 1)].
                                MutationStep.of("INSERT INTO c VALUES (null)", spec[1]),
                                MutationStep.of("TRUNCATE TABLE c", "ax\tbx\n"),
                                MutationStep.of("INSERT INTO c VALUES (1)", "ax\tbx\n10\t2\n")
                        ));
            }

            // Full-fat mode across the same 3 phases
            execute("TRUNCATE TABLE c");
            execute("INSERT INTO c VALUES (1)");
            try (
                    RecordCursorFactory leftFactory = compile(leftIntSql, true);
                    RecordCursorFactory rightFactory = compile(rightIntSql, true);
                    RecordCursorFactory fullFactory = compile(fullIntSql, true)
            ) {
                assertFactory(leftFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");

                execute("INSERT INTO c VALUES (null)");
                assertFactory(leftFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n0\tnull\n10\t2\n");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\n10\t2\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\n0\tnull\n10\t2\n");

                execute("TRUNCATE TABLE c");
                execute("INSERT INTO c VALUES (1)");
                assertFactory(leftFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");
            }

            // 2. SYMBOL keys with distinct/mismatched symbol tables across a, b, c (VALUE_NOT_FOUND vs VALUE_IS_NULL)
            execute("CREATE TABLE sa (x INT, w SYMBOL)");
            execute("INSERT INTO sa VALUES (10, 'alpha'), (0, null), (8, null)");
            execute("CREATE TABLE sb (x INT, k SYMBOL, u INT)");
            execute("INSERT INTO sb VALUES (2, 'beta', 5), (3, 'alpha', 5), (4, null, 100), (5, null, 9)");
            execute("CREATE TABLE sc (k SYMBOL)");
            execute("INSERT INTO sc VALUES ('gamma'), ('alpha')");

            final String leftSymSql = "SELECT sa.x ax, sb.x bx FROM sa LEFT JOIN sb ON sa.x > sb.u JOIN sc ON sa.w = sc.k AND sb.k = sc.k ORDER BY 1, 2";
            final String rightSymSql = "SELECT sa.x ax, sb.x bx FROM sa RIGHT JOIN sb ON sa.x > sb.u JOIN sc ON sa.w = sc.k AND sb.k = sc.k ORDER BY 1, 2";
            final String fullSymSql = "SELECT sa.x ax, sb.x bx FROM sa FULL JOIN sb ON sa.x > sb.u JOIN sc ON sa.w = sc.k AND sb.k = sc.k ORDER BY 1, 2";
            final String countSymSql = "SELECT count() FROM sa LEFT JOIN sb ON sa.x > sb.u JOIN sc ON sa.w = sc.k AND sb.k = sc.k";

            final String[][] symSpecs = {
                    {leftSymSql, "ax\tbx\n10\t3\n", "ax\tbx\n0\tnull\n10\t3\n"},
                    {rightSymSql, "ax\tbx\n10\t3\n", "ax\tbx\nnull\t4\n10\t3\n"},
                    {fullSymSql, "ax\tbx\n10\t3\n", "ax\tbx\nnull\t4\n0\tnull\n10\t3\n"},
            };
            for (String[] spec : symSpecs) {
                execute("TRUNCATE TABLE sc");
                execute("INSERT INTO sc VALUES ('gamma'), ('alpha')");
                assertQuery(spec[0])
                        .noLeakCheck()
                        .mutateWith("INSERT INTO sc VALUES (null)")
                        .returns(spec[1], spec[2]);
            }
            execute("TRUNCATE TABLE sc");
            execute("INSERT INTO sc VALUES ('gamma'), ('alpha')");
            assertQuery(countSymSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .mutateWith("INSERT INTO sc VALUES (null)")
                    .returns("count\n1\n", "count\n2\n");

            execute("TRUNCATE TABLE sc");
            execute("INSERT INTO sc VALUES ('gamma'), ('alpha')");
            try (
                    RecordCursorFactory leftSym = compile(leftSymSql, true);
                    RecordCursorFactory rightSym = compile(rightSymSql, true);
                    RecordCursorFactory fullSym = compile(fullSymSql, true);
                    RecordCursorFactory countSym = compile(countSymSql, true)
            ) {
                assertFactory(leftSym).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t3\n");
                assertFactory(rightSym).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t3\n");
                assertFactory(fullSym).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t3\n");
                assertFactory(countSym).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n1\n");

                execute("INSERT INTO sc VALUES (null)");
                assertFactory(leftSym).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n0\tnull\n10\t3\n");
                assertFactory(rightSym).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t4\n10\t3\n");
                assertFactory(fullSym).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t4\n0\tnull\n10\t3\n");
                assertFactory(countSym).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n2\n");

                execute("TRUNCATE TABLE sc");
                execute("INSERT INTO sc VALUES ('gamma'), ('alpha')");
            }

            // 3. Non-nullable zero-sentinel SHORT (0::SHORT) and BOOLEAN (false) across DML
            execute("CREATE TABLE sh_a (x INT, w SHORT)");
            execute("INSERT INTO sh_a VALUES (10, 1::SHORT), (0, 0::SHORT), (8, 0::SHORT)");
            execute("CREATE TABLE sh_b (x INT, k SHORT, u INT)");
            execute("INSERT INTO sh_b VALUES (2, 1::SHORT, 5), (3, 0::SHORT, 100), (4, 0::SHORT, 9)");
            execute("CREATE TABLE sh_c (k SHORT)");
            execute("INSERT INTO sh_c VALUES (1::SHORT)");

            final String shortSql = "SELECT sh_a.x ax, sh_b.x bx FROM sh_a FULL JOIN sh_b ON sh_a.x > sh_b.u JOIN sh_c ON sh_a.w = sh_c.k AND sh_b.k = sh_c.k ORDER BY 1, 2";
            assertQuery(shortSql)
                    .noLeakCheck()
                    .mutateWith("INSERT INTO sh_c VALUES (0::SHORT)")
                    .returns("ax\tbx\n10\t2\n", "ax\tbx\nnull\t3\n0\tnull\n10\t2\n");
            execute("TRUNCATE TABLE sh_c");
            execute("INSERT INTO sh_c VALUES (1::SHORT)");
            try (RecordCursorFactory f = compile(shortSql, true)) {
                assertFactory(f).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");
                execute("INSERT INTO sh_c VALUES (0::SHORT)");
                assertFactory(f).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\n0\tnull\n10\t2\n");
                execute("TRUNCATE TABLE sh_c");
                execute("INSERT INTO sh_c VALUES (1::SHORT)");
            }

            execute("CREATE TABLE bo_a (x INT, w BOOLEAN)");
            execute("INSERT INTO bo_a VALUES (10, true), (0, false), (8, false)");
            execute("CREATE TABLE bo_b (x INT, k BOOLEAN, u INT)");
            execute("INSERT INTO bo_b VALUES (2, true, 5), (3, false, 100), (4, false, 9)");
            execute("CREATE TABLE bo_c (k BOOLEAN)");
            execute("INSERT INTO bo_c VALUES (true)");

            final String boolSql = "SELECT bo_a.x ax, bo_b.x bx FROM bo_a FULL JOIN bo_b ON bo_a.x > bo_b.u JOIN bo_c ON bo_a.w = bo_c.k AND bo_b.k = bo_c.k ORDER BY 1, 2";
            assertQuery(boolSql)
                    .noLeakCheck()
                    .mutateWith("INSERT INTO bo_c VALUES (false)")
                    .returns("ax\tbx\n10\t2\n", "ax\tbx\nnull\t3\n0\tnull\n10\t2\n");
            execute("TRUNCATE TABLE bo_c");
            execute("INSERT INTO bo_c VALUES (true)");
            try (RecordCursorFactory f = compile(boolSql, true)) {
                assertFactory(f).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\n10\t2\n");
                execute("INSERT INTO bo_c VALUES (false)");
                assertFactory(f).withContext(sqlExecutionContext).expectSize().returns("ax\tbx\nnull\t3\n0\tnull\n10\t2\n");
                execute("TRUNCATE TABLE bo_c");
                execute("INSERT INTO bo_c VALUES (true)");
            }
        });
    }

    @Test
    public void testImpliedKeyNullExtensionParquetCacheEvictionAndVolatileSlave() throws Exception {
        // Exercises shouldEmitNullExtendedMaster() over:
        // 1. A >256-frame Parquet slave (exceeding ParquetDecodeHint.SCATTERED's 256-buffer cap on
        //    default 256MB cache) and a multi-partition Parquet slave under cache eviction, across
        //    BOOL/BYTE/SHORT/INT keys with unmatched NULL/0/false rows.
        // 2. A non-deterministic filtered slave (FilteredRecordCursorFactory supports random access,
        //    so it enters the light join) verifying shouldEmitNullExtendedMaster() never rewinds
        //    slaveCursor via toTop().
        assertMemoryLeak(() -> {
            final int savedRowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                // >256 Parquet frames via small row groups (270 frames across 10 day partitions).
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);

                execute("CREATE TABLE b_pq ("
                        + "k_bool BOOLEAN, k_byte BYTE, k_short SHORT, k_int INT, v INT, pad VARCHAR, ts TIMESTAMP"
                        + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO b_pq "
                        + "SELECT "
                        + "  (x % 2 = 0), "
                        + "  (x % 20)::BYTE, "
                        + "  (x % 30)::SHORT, "
                        + "  CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 30) + 1)::INT END, "
                        + "  ((x * 17) % 100 + 50)::INT, "
                        + "  lpad(x::STRING, 64, 'p')::VARCHAR, "
                        + "  timestamp_sequence('2025-01-01T00:00:00.000000Z', 320_000_000L) "
                        + "FROM long_sequence(2700)");
                execute("ALTER TABLE b_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

                execute("CREATE TABLE a_pq ("
                        + "k_bool BOOLEAN, k_byte BYTE, k_short SHORT, k_int INT, v INT"
                        + ")");
                execute("INSERT INTO a_pq "
                        + "SELECT "
                        + "  (x % 5 = 0), "
                        + "  CASE WHEN x % 3 = 0 THEN 0::BYTE ELSE ((x % 19) + 1)::BYTE END, "
                        + "  CASE WHEN x % 3 = 0 THEN 0::SHORT ELSE ((x % 29) + 1)::SHORT END, "
                        + "  CASE WHEN x % 3 = 0 THEN NULL ELSE ((x % 30) + 1)::INT END, "
                        + "  CASE WHEN x % 2 = 0 THEN 10 ELSE 100 END "
                        + "FROM long_sequence(60)");

                // Verify light implied-key (ReverseExcludingCursor) matches full-fat bit-for-bit
                // with toTop() across LEFT, RIGHT, and FULL joins on all four key types.
                final String[] sqls = {
                        "SELECT count(b.pad), count() FROM a_pq a LEFT JOIN b_pq b ON a.v > b.v WHERE a.k_bool = b.k_bool",
                        "SELECT count(b.pad), count() FROM a_pq a LEFT JOIN b_pq b ON a.v > b.v WHERE a.k_byte = b.k_byte",
                        "SELECT count(b.pad), count() FROM a_pq a LEFT JOIN b_pq b ON a.v > b.v WHERE a.k_short = b.k_short",
                        "SELECT count(b.pad), count() FROM a_pq a LEFT JOIN b_pq b ON a.v > b.v WHERE a.k_int = b.k_int",
                        "SELECT count(b.pad), count() FROM a_pq a RIGHT JOIN b_pq b ON a.v > b.v WHERE a.k_int = b.k_int",
                        "SELECT count(b.pad), count() FROM a_pq a FULL JOIN b_pq b ON a.v > b.v WHERE a.k_int = b.k_int",
                };
                for (String sql : sqls) {
                    final String expected = fetchFullFatOracle(sql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expected);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, savedRowGroupSize);
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

            // Non-deterministic filtered slave: 1-row table b filtered by rnd_double() < 0.5.
            // Because Phase 1 snapshots b once into slaveChain and shouldEmitNullExtendedMaster()
            // walks slaveChain without calling slaveCursor.toTop(), all 20 identical NULL-key
            // master rows must observe the SAME snapshot of b (either 0 or 20 NULL-extended rows).
            execute("CREATE TABLE a_vol (k INT, v INT)");
            execute("INSERT INTO a_vol SELECT NULL::INT, 100 FROM long_sequence(20)");
            execute("CREATE TABLE b_vol (k INT, v INT)");
            execute("INSERT INTO b_vol VALUES (1, 10)");

            final String volSql = "SELECT count() FROM a_vol a LEFT JOIN (SELECT k, v FROM b_vol WHERE rnd_double() < 0.5) b ON a.v > b.v WHERE a.k = b.k";
            try (RecordCursorFactory factory = compile(volSql, false)) {
                assertPlanContains(factory, "Hash Left Outer Join Light");
                assertPlanContains(factory, "impliedKey: true");
                for (int iter = 0; iter < 16; iter++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        final long cnt = cursor.getRecord().getLong(0);
                        Assert.assertTrue("expected all-or-nothing snapshot (0 or 20), got " + cnt, cnt == 0L || cnt == 20L);
                    }
                }
            }
        });
    }

    @Test
    public void testPrePhase2MasterOnlyJoinKeyFilterPrunesSkewedBuckets() throws Exception {
        // Verifies gated pre-Phase-2 master-only JoinKeyFilter pruning across:
        // - S1.07 (BOOL skewed 90% false + c_true_only on a.k = c.k WHERE a.k = b.k)
        // - INT 90% NULL skewed + c_nonnull on a.k = c.k WHERE a.k = b.k
        // - 3-table selective c on unrelated master column a.x = c.x WHERE a.k = b.k
        // - Master-only and slave-only ON filters with selective c
        // - RIGHT and FULL joins when c rejects the master NULL sentinel
        // - Adversarial ordering (1,500 matching rows first so the 1,024-row gate turns off,
        //   followed by 1,500 skewed dropped rows re-arming the gate via CHAIN_STEP_RECHECK)
        // - Non-selective 100%-matching c on uniform keys (correctness + toTop parity)
        final int n = 2_000;
        final long maxLinearChecks = 100_000L;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_s107 (k BOOLEAN, ki INT, x INT, v INT)");
            execute("INSERT INTO a_s107 "
                    + "SELECT (x % 20 = 0), "
                    + "CASE WHEN x % 20 != 0 THEN NULL ELSE ((x % 50) + 1)::INT END, "
                    + "x::INT, ((x * 31) % 100)::INT FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_s107 (k BOOLEAN, ki INT, v INT)");
            execute("INSERT INTO b_s107 "
                    + "SELECT (x % 20 = 0), "
                    + "CASE WHEN x % 20 != 0 THEN NULL ELSE ((x % 50) + 1)::INT END, "
                    + "((x * 17) % 100)::INT FROM long_sequence(" + n + ")");
            execute("CREATE TABLE c_true (k BOOLEAN)");
            execute("INSERT INTO c_true VALUES (true)");
            execute("CREATE TABLE c_nonnull (ki INT)");
            execute("INSERT INTO c_nonnull SELECT x::INT FROM long_sequence(50)");
            execute("CREATE TABLE c_sel_x (x INT)");
            execute("INSERT INTO c_sel_x SELECT (x * 100)::INT FROM long_sequence(20)");

            // Adversarial ordering: 1,500 matching rows first (turns gate off at 1,024),
            // followed by 1,500 skewed false rows (1,500 x 1,500 = 2.25M without re-arming).
            execute("CREATE TABLE a_adv (k BOOLEAN, v INT)");
            execute("INSERT INTO a_adv SELECT (x <= 1500), ((x * 31) % 100)::INT FROM long_sequence(3000)");
            execute("CREATE TABLE b_adv (k BOOLEAN, v INT)");
            execute("INSERT INTO b_adv SELECT (x <= 10), ((x * 17) % 100)::INT FROM long_sequence(1510)");

            // Independent primitive-array model matching a_s107, b_s107, a_adv, and b_adv.
            final int[] aBoolK = new int[n];
            final int[] aKi = new int[n];
            final int[] aX = new int[n];
            final int[] aV = new int[n];
            final int[] bBoolK = new int[n];
            final int[] bKi = new int[n];
            final int[] bV = new int[n];
            for (int i = 0; i < n; i++) {
                final int x = i + 1;
                aBoolK[i] = (x % 20 == 0) ? 1 : 0;
                aKi[i] = (x % 20 != 0) ? Numbers.INT_NULL : ((x % 50) + 1);
                aX[i] = x;
                aV[i] = (x * 31) % 100;
                bBoolK[i] = (x % 20 == 0) ? 1 : 0;
                bKi[i] = (x % 20 != 0) ? Numbers.INT_NULL : ((x % 50) + 1);
                bV[i] = (x * 17) % 100;
            }
            final int[] aAdvK = new int[3_000];
            final int[] aAdvV = new int[3_000];
            for (int i = 0; i < aAdvK.length; i++) {
                final int x = i + 1;
                aAdvK[i] = (x <= 1_500) ? 1 : 0;
                aAdvV[i] = (x * 31) % 100;
            }
            final int[] bAdvK = new int[1_510];
            final int[] bAdvV = new int[1_510];
            for (int i = 0; i < bAdvK.length; i++) {
                final int x = i + 1;
                bAdvK[i] = (x <= 10) ? 1 : 0;
                bAdvV[i] = (x * 17) % 100;
            }
            final IntPredicate inCTrue = k -> k == 1;
            final IntPredicate inCNonNull = k -> k >= 1 && k <= 50;
            final IntPredicate inCSelX = x -> x >= 100 && x <= 2_000 && x % 100 == 0;

            final String[] linearQueries = {
                    "SELECT count() FROM a_s107 a LEFT JOIN b_s107 b ON a.v < b.v JOIN c_true c ON a.k = c.k WHERE a.k = b.k",
                    "SELECT count() FROM a_s107 a LEFT JOIN b_s107 b ON a.v < b.v JOIN c_nonnull c ON a.ki = c.ki WHERE a.ki = b.ki",
                    "SELECT count() FROM a_s107 a LEFT JOIN b_s107 b ON a.v < b.v JOIN c_sel_x c ON a.x = c.x WHERE a.k = b.k",
                    "SELECT count() FROM a_s107 a LEFT JOIN b_s107 b ON a.v < b.v JOIN c_sel_x c ON a.x = c.x WHERE a.ki = b.ki",
                    "SELECT count() FROM a_s107 a LEFT JOIN b_s107 b ON a.v > 50 JOIN c_true c ON a.k = c.k WHERE a.k = b.k",
                    "SELECT count() FROM a_s107 a LEFT JOIN b_s107 b ON b.v > 50 JOIN c_true c ON a.k = c.k WHERE a.k = b.k",
                    "SELECT count() FROM a_s107 a RIGHT JOIN b_s107 b ON a.v < b.v JOIN c_true c ON a.k = c.k WHERE a.k = b.k",
                    "SELECT count() FROM a_s107 a FULL JOIN b_s107 b ON a.v < b.v JOIN c_true c ON a.k = c.k WHERE a.k = b.k",
                    "SELECT count() FROM a_s107 a RIGHT JOIN b_s107 b ON a.v < b.v JOIN c_nonnull c ON a.ki = c.ki WHERE a.ki = b.ki",
                    "SELECT count() FROM a_s107 a FULL JOIN b_s107 b ON a.v < b.v JOIN c_nonnull c ON a.ki = c.ki WHERE a.ki = b.ki",
                    "SELECT count() FROM a_adv a LEFT JOIN b_adv b ON a.v < b.v JOIN c_true c ON a.k = c.k WHERE a.k = b.k",
            };
            final long[] expectedCounts = {
                    masterOnlyOuterJoinOracle(aBoolK, aBoolK, aV, null, bBoolK, bV, inCTrue, 0, 0, "LEFT", 0, null)[0],
                    masterOnlyOuterJoinOracle(aKi, aKi, aV, null, bKi, bV, inCNonNull, Numbers.INT_NULL, Numbers.INT_NULL, "LEFT", 0, null)[0],
                    masterOnlyOuterJoinOracle(aBoolK, aX, aV, null, bBoolK, bV, inCSelX, 0, Numbers.INT_NULL, "LEFT", 0, null)[0],
                    masterOnlyOuterJoinOracle(aKi, aX, aV, null, bKi, bV, inCSelX, Numbers.INT_NULL, Numbers.INT_NULL, "LEFT", 0, null)[0],
                    masterOnlyOuterJoinOracle(aBoolK, aBoolK, aV, null, bBoolK, bV, inCTrue, 0, 0, "LEFT", 1, null)[0],
                    masterOnlyOuterJoinOracle(aBoolK, aBoolK, aV, null, bBoolK, bV, inCTrue, 0, 0, "LEFT", 2, null)[0],
                    masterOnlyOuterJoinOracle(aBoolK, aBoolK, aV, null, bBoolK, bV, inCTrue, 0, 0, "RIGHT", 0, null)[0],
                    masterOnlyOuterJoinOracle(aBoolK, aBoolK, aV, null, bBoolK, bV, inCTrue, 0, 0, "FULL", 0, null)[0],
                    masterOnlyOuterJoinOracle(aKi, aKi, aV, null, bKi, bV, inCNonNull, Numbers.INT_NULL, Numbers.INT_NULL, "RIGHT", 0, null)[0],
                    masterOnlyOuterJoinOracle(aKi, aKi, aV, null, bKi, bV, inCNonNull, Numbers.INT_NULL, Numbers.INT_NULL, "FULL", 0, null)[0],
                    masterOnlyOuterJoinOracle(aAdvK, aAdvK, aAdvV, null, bAdvK, bAdvV, inCTrue, 0, 0, "LEFT", 0, null)[0],
            };

            for (int q = 0; q < linearQueries.length; q++) {
                final String sql = linearQueries[q];
                final String expected = "count\n" + expectedCounts[q] + "\n";

                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("impliedKey: true")
                            .returns(expected);

                    final long[] rowsAndChecks = countRowsAndBreakerChecks(sql, isFullFat);
                    Assert.assertEquals(1L, rowsAndChecks[0]);
                    Assert.assertTrue(
                            "expected linear breaker checks (< " + maxLinearChecks + "), got " + rowsAndChecks[1]
                                    + " for fullFat=" + isFullFat + " sql=" + sql,
                            rowsAndChecks[1] < maxLinearChecks
                    );
                }
            }

            // Non-selective 100%-matching c on uniform keys (gate turns off after 1,024 rows).
            execute("CREATE TABLE a_unif (k INT, x INT, v INT)");
            execute("INSERT INTO a_unif SELECT x::INT, x::INT, (x % 100)::INT FROM long_sequence(2500)");
            execute("CREATE TABLE b_unif (k INT, v INT)");
            execute("INSERT INTO b_unif SELECT x::INT, ((x % 100) + 1)::INT FROM long_sequence(2500)");
            execute("CREATE TABLE c_all (x INT)");
            execute("INSERT INTO c_all SELECT x::INT FROM long_sequence(2500)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("SELECT count() FROM a_unif a LEFT JOIN b_unif b ON a.v < b.v JOIN c_all c ON a.x = c.x WHERE a.k = b.k")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2500\n");
            }
        });
    }

    @Test
    public void testPrePhase2MasterOnlyJoinKeyFilterLongChainKeptDroppedAndNullPaths() throws Exception {
        // Exercises every ImpliedKeyFilterGate long-chain path after the 1,024-row sample turns
        // the pre-probe gate off, in both Light (LIFO LongChain) and Full-Fat (FIFO RecordChain):
        // 1. Kept master rows hitting >=20-row buckets:
        //    - k=2 (20 all-matching): isRowDroppedOnLongChain() returns false in the resume loop
        //    - k=3 (16 miss + 5 match + 16 miss): symmetric padding forces both LIFO Light and
        //      FIFO Full-Fat through step 16 in the initial loop with isRowDroppedOnLongChain() == false
        //    - k=NULL kept unmatched + kept matching: initial-loop kept check, !masterDroppedInChain == true,
        //      NULL-extension emission, and resume-loop kept check
        //    - k=NULL dropped row + 1,500 trailing dropped rows: initial-loop masterDroppedInChain = true; break;
        //      and re-arm keeping breaker checks linear
        // 2. Dropped NULL-key master row with slave-only ON (slaveHasAnyFilterMatch == false) and
        //    throwing intervening WHERE (a.x = 1 OR b.ch < 9): kills mutations to !masterDroppedInChain
        //    because shouldEmitNullExtendedMaster() would otherwise emit the dropped NULL-extended row
        //    into FilteredRecordCursorFactory and throw ImplicitCastException on b.ch == '\0'.
        // 3. RIGHT and FULL joins with NULL in c (!isPhase3PrunedByMasterNull) hitting >=16-row
        //    NULL buckets in both the initial and resume loops: exercises canPruneCurrentMasterRow() == false
        //    so Phase 2 still calls markSlaveMatched() and Phase 3 emits no spurious slave rows.
        final long maxLinearChecks = 50_000L;
        assertMemoryLeak(() -> {
            // 1. Post-1,024 kept-row and dropped-row long-chain buckets (LEFT JOIN)
            execute("CREATE TABLE c_long (x INT)");
            execute("INSERT INTO c_long VALUES (1)");

            execute("CREATE TABLE b_long (id INT, k INT, v INT)");
            execute("INSERT INTO b_long VALUES (1, 1, 100)");
            execute("INSERT INTO b_long SELECT (100 + x)::INT, 2, 100 FROM long_sequence(20)");
            execute("INSERT INTO b_long SELECT (200 + x)::INT, 3, CASE WHEN x BETWEEN 17 AND 21 THEN 100 ELSE 0 END FROM long_sequence(37)");
            execute("INSERT INTO b_long SELECT (300 + x)::INT, null, 50 FROM long_sequence(200)");

            execute("CREATE TABLE a_long (id INT, k INT, x INT, v INT)");
            execute("INSERT INTO a_long SELECT x::INT, 1, 1, 10 FROM long_sequence(1024)");
            execute("""
                    INSERT INTO a_long VALUES
                        (1025, 2, 1, 10),
                        (1026, 3, 1, 10),
                        (1027, null, 1, 10),
                        (1028, null, 1, 200),
                        (1029, null, 1, 200),
                        (1030, null, 1, 200)
                    """);
            execute("INSERT INTO a_long SELECT (1030 + x)::INT, null, 999, 200 FROM long_sequence(1501)");

            final int aLongLen = 1_024 + 6 + 1_501;
            final int[] aLongK = new int[aLongLen];
            final int[] aLongX = new int[aLongLen];
            final int[] aLongV = new int[aLongLen];
            for (int i = 0; i < 1_024; i++) {
                aLongK[i] = 1;
                aLongX[i] = 1;
                aLongV[i] = 10;
            }
            aLongK[1_024] = 2;
            aLongX[1_024] = 1;
            aLongV[1_024] = 10;
            aLongK[1_025] = 3;
            aLongX[1_025] = 1;
            aLongV[1_025] = 10;
            aLongK[1_026] = Numbers.INT_NULL;
            aLongX[1_026] = 1;
            aLongV[1_026] = 10;
            for (int i = 1_027; i <= 1_029; i++) {
                aLongK[i] = Numbers.INT_NULL;
                aLongX[i] = 1;
                aLongV[i] = 200;
            }
            for (int i = 1_030; i < aLongLen; i++) {
                aLongK[i] = Numbers.INT_NULL;
                aLongX[i] = 999;
                aLongV[i] = 200;
            }

            final int bLongLen = 1 + 20 + 37 + 200;
            final int[] bLongId = new int[bLongLen];
            final int[] bLongK = new int[bLongLen];
            final int[] bLongV = new int[bLongLen];
            int bPos = 0;
            bLongId[bPos] = 1;
            bLongK[bPos] = 1;
            bLongV[bPos++] = 100;
            for (int i = 1; i <= 20; i++) {
                bLongId[bPos] = 100 + i;
                bLongK[bPos] = 2;
                bLongV[bPos++] = 100;
            }
            for (int i = 1; i <= 37; i++) {
                bLongId[bPos] = 200 + i;
                bLongK[bPos] = 3;
                bLongV[bPos++] = (i >= 17 && i <= 21) ? 100 : 0;
            }
            for (int i = 1; i <= 200; i++) {
                bLongId[bPos] = 300 + i;
                bLongK[bPos] = Numbers.INT_NULL;
                bLongV[bPos++] = 50;
            }

            final IntPredicate inCLong = x -> x == 1;
            final TreeMap<Integer, long[]> perKeyStats = new TreeMap<>();
            masterOnlyOuterJoinOracle(
                    aLongK, aLongX, aLongV, bLongId, bLongK, bLongV,
                    inCLong, Numbers.INT_NULL, Numbers.INT_NULL, "LEFT", 0, perKeyStats
            );
            final String expectedLongBuckets = formatPerKeyOracle(perKeyStats);

            final String longChainSql = """
                    SELECT a.k, count() cnt, count(b.id) matched, sum(b.id) bsum
                    FROM a_long a
                    LEFT JOIN b_long b ON a.v < b.v
                    JOIN c_long c ON a.x = c.x
                    WHERE a.k = b.k
                    GROUP BY a.k
                    ORDER BY 1
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";
                assertQuery(longChainSql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize()
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns(expectedLongBuckets);

                final long[] rowsAndChecks = countRowsAndBreakerChecks(longChainSql, isFullFat);
                Assert.assertEquals(4L, rowsAndChecks[0]);
                Assert.assertTrue(
                        "expected linear breaker checks after initial-loop re-arm (< " + maxLinearChecks
                                + "), got " + rowsAndChecks[1] + " for fullFat=" + isFullFat,
                        rowsAndChecks[1] < maxLinearChecks
                );
            }

            // 2. Dropped NULL-key master row with slave-only ON (slaveHasAnyFilterMatch == false)
            //    and throwing intervening WHERE (a.x = 1 OR b.ch < 9).
            execute("CREATE TABLE b_drop_so (k INT, v INT, ch CHAR)");
            execute("INSERT INTO b_drop_so VALUES (1, 1, '1')");
            execute("INSERT INTO b_drop_so SELECT null, 1, '1' FROM long_sequence(20)");

            execute("CREATE TABLE a_drop_so (id INT, k INT, x INT)");
            execute("INSERT INTO a_drop_so SELECT x::INT, 1, 1 FROM long_sequence(1023)");
            execute("""
                    INSERT INTO a_drop_so VALUES
                        (1024, null, 1),
                        (1025, null, 999),
                        (1026, null, 999)
                    """);

            final String slaveOnlyThrowingWhereSql = """
                    SELECT a.id, b.v
                    FROM a_drop_so a
                    LEFT JOIN b_drop_so b ON b.v > 50
                    JOIN c_long c ON a.x = c.x
                    WHERE a.k = b.k AND (a.x = 1 OR b.ch < 9)
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";
                assertQuery(slaveOnlyThrowingWhereSql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .noRandomAccess()
                        .expectSize(isFullFat)
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "Filter")
                        .withPlanNotContaining("Nested Loop")
                        .returns("id\tv\n1024\tnull\n");
            }

            // 3. Post-1,024 RIGHT and FULL joins with NULL in c (!isPhase3PrunedByMasterNull):
            //    dropped NULL-key master row hits >=16-row NULL bucket in initial loop (a_rf_init)
            //    and resume loop (a_rf_resume); canPruneCurrentMasterRow() must return false so
            //    markSlaveMatched() still runs and Phase 3 emits no spurious unmatched slave rows.
            execute("CREATE TABLE c_null (x INT)");
            execute("INSERT INTO c_null VALUES (1), (null)");

            execute("CREATE TABLE b_rf (id INT, k INT, v INT)");
            execute("INSERT INTO b_rf VALUES (1, 1, 300)");
            execute("INSERT INTO b_rf SELECT (100 + x)::INT, null, CASE WHEN x BETWEEN 17 AND 21 THEN 100 WHEN x = 38 THEN 0 ELSE 5 END FROM long_sequence(38)");
            execute("INSERT INTO b_rf SELECT (500 + x)::INT, 2, 300 FROM long_sequence(20)");

            execute("CREATE TABLE a_rf_init (id INT, k INT, x INT, v INT)");
            execute("INSERT INTO a_rf_init SELECT x::INT, 1, 1, 200 FROM long_sequence(1024)");
            execute("INSERT INTO a_rf_init VALUES (1025, null, 999, 50), (1026, 2, 1, 200)");

            execute("CREATE TABLE a_rf_resume (id INT, k INT, x INT, v INT)");
            execute("INSERT INTO a_rf_resume SELECT x::INT, 1, 1, 200 FROM long_sequence(1024)");
            execute("INSERT INTO a_rf_resume VALUES (1025, null, 999, 1), (1026, 2, 1, 200)");

            final int[] bRfId = new int[59];
            final int[] bRfK = new int[59];
            final int[] bRfV = new int[59];
            bRfId[0] = 1;
            bRfK[0] = 1;
            bRfV[0] = 300;
            for (int x = 1; x <= 38; x++) {
                bRfId[x] = 100 + x;
                bRfK[x] = Numbers.INT_NULL;
                bRfV[x] = (x >= 17 && x <= 21) ? 100 : (x == 38 ? 0 : 5);
            }
            for (int x = 1; x <= 20; x++) {
                bRfId[38 + x] = 500 + x;
                bRfK[38 + x] = 2;
                bRfV[38 + x] = 300;
            }

            final int[] aRfK = new int[1_026];
            final int[] aRfX = new int[1_026];
            final int[] aRfInitV = new int[1_026];
            final int[] aRfResumeV = new int[1_026];
            for (int i = 0; i < 1_024; i++) {
                aRfK[i] = 1;
                aRfX[i] = 1;
                aRfInitV[i] = 200;
                aRfResumeV[i] = 200;
            }
            aRfK[1_024] = Numbers.INT_NULL;
            aRfX[1_024] = 999;
            aRfInitV[1_024] = 50;
            aRfResumeV[1_024] = 1;
            aRfK[1_025] = 2;
            aRfX[1_025] = 1;
            aRfInitV[1_025] = 200;
            aRfResumeV[1_025] = 200;

            final IntPredicate inCNull = x -> x == 1 || x == Numbers.INT_NULL;
            final String[][] rfCases = {
                    {"a_rf_init", "c_null", "RIGHT"},
                    {"a_rf_init", "c_null", "FULL"},
                    {"a_rf_resume", "c_null", "RIGHT"},
                    {"a_rf_resume", "c_null", "FULL"},
                    {"a_rf_init", "c_long", "RIGHT"},
                    {"a_rf_init", "c_long", "FULL"},
            };
            for (String[] rfCase : rfCases) {
                final String tableA = rfCase[0];
                final String tableC = rfCase[1];
                final String joinType = rfCase[2];
                final int[] aVals = tableA.equals("a_rf_init") ? aRfInitV : aRfResumeV;
                final IntPredicate inC = tableC.equals("c_null") ? inCNull : inCLong;
                final long[] stats = masterOnlyOuterJoinOracle(
                        aRfK, aRfX, aVals, bRfId, bRfK, bRfV,
                        inC, Numbers.INT_NULL, Numbers.INT_NULL, joinType, 0, null
                );
                final String expected = "cnt\ta_matched\tb_matched\tbsum\n"
                        + stats[0] + '\t' + stats[1] + '\t' + stats[2] + '\t' + stats[3] + '\n';
                final String rfSql = "SELECT count() cnt, count(a.id) a_matched, count(b.id) b_matched, sum(b.id) bsum "
                        + "FROM " + tableA + " a " + joinType + " JOIN b_rf b ON a.v < b.v "
                        + "JOIN " + tableC + " c ON a.x = c.x WHERE a.k = b.k";
                final String joinPlan = joinType.equals("RIGHT") ? "Hash Right Outer Join" : "Hash Full Outer Join";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String modeSuffix = isFullFat ? "" : " Light";
                    assertQuery(rfSql)
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(joinPlan + modeSuffix, "impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testPrePhase2MasterOnlyJoinKeyFilterRightFullSoundnessAcrossDml() throws Exception {
        // Soundness test for RIGHT and FULL joins when a master-only JoinKeyFilter (a.x = c.x)
        // rejects a NULL-key master row that matches a NULL-key slave row:
        //   a = (k=null, x=99, v=10) matches b = (k=null, v=50) on a.v < b.v.
        // When c contains NULL on x, Phase 2 MUST still run for a=(null, 99, 10) to mark
        // b=(null, 50) matched; otherwise Phase 3 would emit spurious (null, null, null, 50).
        // Meanwhile b=(null, 5) matches no row of a and MUST be emitted when c contains NULL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ra (k INT, x INT, v INT)");
            execute("INSERT INTO ra VALUES (null, 99, 10), (1, 1, 10), (null, 1, 100)");
            execute("CREATE TABLE rb (k INT, v INT)");
            execute("INSERT INTO rb VALUES (null, 50), (null, 5), (1, 50)");
            execute("CREATE TABLE rc (x INT)");
            execute("INSERT INTO rc VALUES (1)");

            // Master-only ON filter soundness: a=(k=1, x=99, v=100) is non-NULL on k and rejected
            // by c=(x=null), yet satisfies a.v > 50 so masterHasAnyFilterMatch must become true
            // and suppress NULL-extended b rows in Phase 3.
            execute("CREATE TABLE ma (k INT, x INT, v INT)");
            execute("INSERT INTO ma VALUES (1, 99, 100)");
            execute("CREATE TABLE mb (k INT, v INT)");
            execute("INSERT INTO mb VALUES (null, 1)");
            execute("CREATE TABLE mc (x INT)");
            execute("INSERT INTO mc VALUES (null)");

            final String rightSql = "SELECT ra.x ax, rb.v bv FROM ra RIGHT JOIN rb ON ra.v < rb.v JOIN rc ON ra.x = rc.x WHERE ra.k = rb.k ORDER BY 1, 2";
            final String fullSql = "SELECT ra.x ax, rb.v bv FROM ra FULL JOIN rb ON ra.v < rb.v JOIN rc ON ra.x = rc.x WHERE ra.k = rb.k ORDER BY 1, 2";
            final String masterOnlyRightSql = "SELECT ma.x ax, mb.v bv FROM ma RIGHT JOIN mb ON ma.v > 50 JOIN mc ON ma.x = mc.x WHERE ma.k = mb.k ORDER BY 1, 2";
            final String masterOnlyFullSql = "SELECT ma.x ax, mb.v bv FROM ma FULL JOIN mb ON ma.v > 50 JOIN mc ON ma.x = mc.x WHERE ma.k = mb.k ORDER BY 1, 2";

            // Light mode: Phase 1 (rc={1}) -> Phase 2 (INSERT NULL) -> Phase 3 (remove NULL)
            final String[][] specs = {
                    {rightSql, "ax\tbv\n1\t50\n", "ax\tbv\nnull\t5\n1\t50\n"},
                    {fullSql, "ax\tbv\n1\tnull\n1\t50\n", "ax\tbv\nnull\t5\n1\tnull\n1\t50\n"},
            };
            for (String[] spec : specs) {
                execute("TRUNCATE TABLE rc");
                assertQuery(spec[0])
                        .noLeakCheck()
                        .mutateStepwise(mutationSteps(
                                // Phase 1: rc has only x=1 (no NULL) -> Phase 3 pruned by masterNullRecord.
                                MutationStep.of("INSERT INTO rc VALUES (1)", spec[1]),
                                // Phase 2: INSERT NULL into rc -> must NOT emit spurious (null, 50) for rb=(null, 50)
                                // [matched by ra=(null, 99, 10)], and MUST emit (null, 5) for truly unmatched rb=(null, 5).
                                MutationStep.of("INSERT INTO rc VALUES (null)", spec[2]),
                                // Phase 3: Remove NULL from rc -> same factory prunes Phase 3 again.
                                MutationStep.of("TRUNCATE TABLE rc", "ax\tbv\n"),
                                MutationStep.of("INSERT INTO rc VALUES (1)", spec[1])
                        ));
            }

            // Full-fat mode across the same 3 phases
            execute("TRUNCATE TABLE rc");
            execute("INSERT INTO rc VALUES (1)");
            try (
                    RecordCursorFactory rightFactory = compile(rightSql, true);
                    RecordCursorFactory fullFactory = compile(fullSql, true)
            ) {
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbv\n1\t50\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbv\n1\tnull\n1\t50\n");

                execute("INSERT INTO rc VALUES (null)");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbv\nnull\t5\n1\t50\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbv\nnull\t5\n1\tnull\n1\t50\n");

                execute("TRUNCATE TABLE rc");
                execute("INSERT INTO rc VALUES (1)");
                assertFactory(rightFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbv\n1\t50\n");
                assertFactory(fullFactory).withContext(sqlExecutionContext).expectSize().returns("ax\tbv\n1\tnull\n1\t50\n");
            }

            // Master-only ON filter on RIGHT/FULL with NULL in mc: ma=(1, 99, 100) satisfies
            // ma.v > 50, so mb=(null, 1) IS matched and must NOT emit (null, 1).
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(masterOnlyRightSql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .returns("ax\tbv\n");
                assertQuery(masterOnlyFullSql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .returns("ax\tbv\n");
            }
        });
    }

    @Test
    public void testSinglePassNullKeyScanDirectNullBucketMatch() throws Exception {
        // Exercises the direct NULL-bucket match arm of scanNullKeySinglePass() (rawOff == skipRawOff
        // with filter.getBool(record) == true), covering:
        // - LEFT and FULL joins (isPreservingSlave false vs true -> markSlaveMatched() suppresses Phase 3)
        // - remaining NULL-bucket chain handoff (nextSkipOffset != CHAIN_END) and last-element match (CHAIN_END)
        // - non-NULL suppression after all NULL-bucket rows are exhausted (else-if with nextSkipOffset == CHAIN_END)
        // - consecutiveNullMisses reset to 0 on direct match (verified via exact ON evaluation count).
        assertMemoryLeak(() -> {
            // 1. Direct NULL-bucket matches with remaining chain handoff (nextSkipOffset != CHAIN_END):
            //    b5 (highest offset, k=null, u=90) matches a3(v=100) directly before any non-NULL row,
            //    and hands off b3 -> b1 to slaveChainCursor.
            //    b4 (k=2, u=500) fails a6(v=45) so scan reaches b3 (k=null, u=40) directly and hands off b1.
            //    b5 matches ONLY on this direct arm, so FULL JOIN Phase 3 would emit a spurious (null, 5)
            //    if markSlaveMatched() did not run.
            execute("CREATE TABLE sp_b2 (id INT, k INT, u INT)");
            execute("INSERT INTO sp_b2 VALUES (1, null, 15), (2, 1, 25), (3, null, 40), (4, 2, 500), (5, null, 90)");
            execute("CREATE TABLE sp_a2 (id INT, k INT, v INT)");
            execute("INSERT INTO sp_a2 VALUES "
                    + "(1, null, 0), (2, null, 0), (3, null, 100), "
                    + "(4, null, 0), (5, null, 0), (6, null, 45)");

            final String expectedChainHandoff = """
                    aid\tbid
                    1\tnull
                    2\tnull
                    3\t1
                    3\t3
                    3\t5
                    4\tnull
                    5\tnull
                    6\t1
                    6\t3
                    """;
            for (String join : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                final String sql = "SELECT a.id aid, b.id bid FROM sp_a2 a " + join + " sp_b2 b ON a.v > b.u WHERE a.k = b.k ORDER BY 1, 2";
                Assert.assertEquals(expectedChainHandoff, fetchFullFatOracle(sql));
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedChainHandoff);
            }

            // 2. Last NULL-bucket element (nextSkipOffset == CHAIN_END):
            //    a3(v=60) skips b3(u=500) and matches the sole NULL row b2(u=50) directly with CHAIN_END.
            //    a6(v=20) skips b3(u=500) and b2(u=50, exhausting the NULL chain) then hits non-NULL b1(u=10)
            //    in the else-if branch with nextSkipOffset == CHAIN_END (SINGLE_PASS_SUPPRESSED).
            execute("CREATE TABLE sp_b3 (id INT, k INT, u INT)");
            execute("INSERT INTO sp_b3 VALUES (1, 1, 10), (2, null, 50), (3, 2, 500)");
            execute("CREATE TABLE sp_a3 (id INT, k INT, v INT)");
            execute("INSERT INTO sp_a3 VALUES "
                    + "(1, null, 0), (2, null, 0), (3, null, 60), "
                    + "(4, null, 0), (5, null, 0), (6, null, 20)");

            final String expectedLastNullElement = """
                    aid\tbid
                    1\tnull
                    2\tnull
                    3\t2
                    4\tnull
                    5\tnull
                    """;
            for (String join : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                final String sql = "SELECT a.id aid, b.id bid FROM sp_a3 a " + join + " sp_b3 b ON a.v > b.u WHERE a.k = b.k ORDER BY 1, 2";
                Assert.assertEquals(expectedLastNullElement, fetchFullFatOracle(sql));
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedLastNullElement);
            }

            // 3. Direct match resets consecutiveNullMisses to 0:
            //    a1(v=0), a2(v=0) each evaluate b1 + b2 (4 calls) and arm single-pass.
            //    a3(v=20) enters scanNullKeySinglePass(), tests higher-offset non-NULL b2(u=999) first,
            //    then matches b1(u=10) directly (2 calls) and resets consecutiveNullMisses to 0.
            //    a4(v=20) therefore uses normal Phase 2 and evaluates only b1 (1 call -> 7 total, not 8).
            execute("CREATE TABLE sp_vb2 (id INT, k INT, u INT)");
            execute("INSERT INTO sp_vb2 VALUES (1, null, 10), (2, 1, 999)");
            execute("CREATE TABLE sp_va2 (id INT, k INT, v INT)");
            execute("INSERT INTO sp_va2 VALUES (1, null, 0), (2, null, 0), (3, null, 20), (4, null, 20)");

            final AtomicLong onClockCalls = new AtomicLong();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public long getMicrosecondTimestamp() {
                    return 1_700_000_000_000_000L + onClockCalls.incrementAndGet();
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                final String expectedReset = """
                        aid\tbid
                        1\tnull
                        2\tnull
                        3\t1
                        4\t1
                        """;
                assertQueryWithEvalCount(
                        "SELECT a.id aid, b.id bid FROM sp_va2 a LEFT JOIN sp_vb2 b ON systimestamp() > 0 AND a.v > b.u WHERE a.k = b.k ORDER BY 1, 2",
                        false,
                        ctx,
                        "Hash Left Outer Join Light",
                        onClockCalls,
                        7L,
                        expectedReset
                );
                assertQueryWithEvalCount(
                        "SELECT a.id aid, b.id bid FROM sp_va2 a FULL JOIN sp_vb2 b ON systimestamp() > 0 AND a.v > b.u WHERE a.k = b.k ORDER BY 1, 2",
                        false,
                        ctx,
                        "Hash Full Outer Join Light",
                        onClockCalls,
                        7L,
                        expectedReset
                );
            }
        });
    }

    @Test
    public void testJoinKeyFilterSkipsQuadraticScanOnMostlyNullKeys() throws Exception {
        // With N = 2,000 and 50% NULL-sentinel keys failing the correlated ON predicate, an unpruned
        // per-row opposite-side scan performs > 1,000 * 2,000 = 2,000,000 circuit-breaker checks.
        // With JoinKeyFilter pruning from the downstream INNER hash join (whose table has no NULL key),
        // execution stays O(N) (< 50,000 breaker checks) even when every NULL-key row has a distinct
        // correlated column value.
        final int n = 2_000;
        final long maxLinearChecks = 50_000L;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_left (x INT, w INT)");
            execute("INSERT INTO a_left SELECT CASE WHEN x % 2 = 0 THEN (-x)::INT ELSE 100 END, CASE WHEN x % 2 = 0 THEN NULL ELSE x::INT END FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_left (x INT, k INT, u INT)");
            execute("INSERT INTO b_left SELECT x::INT, x::INT, 10 FROM long_sequence(" + n + ")");
            execute("CREATE TABLE c_no_null (k INT)");
            execute("INSERT INTO c_no_null SELECT x::INT FROM long_sequence(" + n + ")");

            execute("CREATE TABLE a_right (x INT, w INT)");
            execute("INSERT INTO a_right SELECT 10, x::INT FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_right (x INT, k INT, u INT)");
            execute("INSERT INTO b_right SELECT x::INT, CASE WHEN x % 2 = 0 THEN NULL ELSE x::INT END, CASE WHEN x % 2 = 0 THEN (100 + x)::INT ELSE 0 END FROM long_sequence(" + n + ")");

            execute("CREATE TABLE d_extra (k INT)");
            execute("INSERT INTO d_extra VALUES (1)");

            execute("CREATE TABLE a_short (x INT, w SHORT)");
            execute("INSERT INTO a_short SELECT CASE WHEN x % 2 = 0 THEN (-x)::INT ELSE 100 END, CASE WHEN x % 2 = 0 THEN 0::SHORT ELSE x::SHORT END FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_short (x INT, k SHORT, u INT)");
            execute("INSERT INTO b_short SELECT x::INT, x::SHORT, 10 FROM long_sequence(" + n + ")");
            execute("CREATE TABLE c_short (k SHORT)");
            execute("INSERT INTO c_short SELECT x::SHORT FROM long_sequence(" + n + ")");

            final String[] queries = {
                    // LEFT JOIN with unique a.x = -i on NULL-key rows
                    "SELECT a.x, b.k FROM a_left a LEFT JOIN b_left b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    // RIGHT JOIN with unique b.u = 100 + i on NULL-key rows
                    "SELECT a.x, b.k FROM a_right a RIGHT JOIN b_right b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    // FULL JOIN with 50% NULL b.k
                    "SELECT a.x, b.k FROM a_right a FULL JOIN b_right b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    // LEFT JOIN with intervening deterministic WHERE filter and RuntimeConstGate before c
                    "SELECT a.x, b.k FROM a_left a LEFT JOIN b_left b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k WHERE (b.u IS NULL OR b.u > 0) AND (SELECT count() > 0 FROM d_extra)",
                    // LEFT JOIN with intervening LEFT JOIN d before c
                    "SELECT a.x, b.k FROM a_left a LEFT JOIN b_left b ON a.x > b.u LEFT JOIN d_extra d ON d.k = a.x JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    // Non-nullable SHORT zero-sentinel (50% 0::SHORT, zero SQL NULLs)
                    "SELECT a.x, b.k FROM a_short a LEFT JOIN b_short b ON a.x > b.u JOIN c_short c ON a.w = c.k AND b.k = c.k",
            };

            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String query : queries) {
                    final long[] rowsAndChecks = countRowsAndBreakerChecks(query, isFullFat);
                    Assert.assertEquals("row count mismatch for fullFat=" + isFullFat + " sql=" + query, n / 2, rowsAndChecks[0]);
                    Assert.assertTrue(
                            "expected linear O(N) circuit-breaker checks (< " + maxLinearChecks + "), got " + rowsAndChecks[1]
                                    + " for fullFat=" + isFullFat + " sql=" + query,
                            rowsAndChecks[1] < maxLinearChecks
                    );
                }

                // Also verify SELECT count() (calculateSize / size path) stays linear
                final String countQuery = "SELECT count() FROM a_left a LEFT JOIN b_left b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k";
                final long[] countRes = countRowsAndBreakerChecks(countQuery, isFullFat);
                Assert.assertEquals(1L, countRes[0]);
                Assert.assertTrue(
                        "expected linear O(N) breaker checks on count(), got " + countRes[1] + " (fullFat=" + isFullFat + ")",
                        countRes[1] < maxLinearChecks
                );
            }
        });
    }

    @Test
    public void testLimitCorrelatedOnAndTrailingUnnestOverImpliedKeyLeftJoin() throws Exception {
        // Covers correlated ON (a.v > b.v) across multi-partition tables, trailing UNNEST after
        // implied-key LEFT JOIN, NULL-key rows (both NULL-extended and ON-matched/dropped),
        // light and full-fat join modes, and both JIT and Java async filters.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, v INT, x INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a VALUES"
                    + " (1, 10, 1, ARRAY[1.0, 2.0], '2025-01-01T00:00:00.000000Z'),"
                    + " (2, 10, 1, ARRAY[3.0, 4.0], '2025-01-01T00:00:01.000000Z'),"
                    + " (3, 10, 1, ARRAY[5.0, 6.0], '2025-01-02T00:00:00.000000Z'),"
                    + " (4, 10, 1, ARRAY[7.0, 8.0], '2025-01-02T00:00:01.000000Z')");
            execute("CREATE TABLE b (k INT, v INT)");
            execute("INSERT INTO b VALUES (3, 1), (4, 1)");

            // Matching rows in day 1, non-matching rows in day 2.
            execute("CREATE TABLE a_tail (k INT, v INT, x INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_tail VALUES"
                    + " (3, 10, 1, ARRAY[10.0], '2025-01-01T00:00:00.000000Z'),"
                    + " (4, 10, 1, ARRAY[20.0], '2025-01-01T00:00:01.000000Z'),"
                    + " (1, 10, 1, ARRAY[30.0, 40.0], '2025-01-02T00:00:00.000000Z'),"
                    + " (2, 10, 1, ARRAY[50.0, 60.0], '2025-01-02T00:00:01.000000Z')");

            // 2-row table where the non-matching tail row alone has 2 array elements (fan-out limit 2).
            execute("CREATE TABLE a_unnest (k INT, v INT, x INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_unnest VALUES"
                    + " (3, 10, 1, ARRAY[10.0, 20.0], '2025-01-01T00:00:00.000000Z'),"
                    + " (1, 10, 1, ARRAY[30.0, 40.0], '2025-01-02T00:00:00.000000Z')");

            // NULL keys: row 0 fails ON -> NULL-extended; row 1 matches b(3,1) on ON -> dropped.
            execute("CREATE TABLE a_null (k INT, v INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_null VALUES"
                    + " (null, 0, 1, '2025-01-01T00:00:00.000000Z'),"
                    + " (null, 10, 1, '2025-01-01T00:00:01.000000Z'),"
                    + " (3, 10, 1, '2025-01-02T00:00:00.000000Z'),"
                    + " (99, 10, 1, '2025-01-02T00:00:01.000000Z')");

            final int savedJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        final String modeSuffix = isFullFat ? "" : " Light";

                        assertQuery("SELECT a.k, a.v, b.v bv FROM a LEFT JOIN b ON a.v > b.v WHERE a.k = b.k AND a.x > 0 LIMIT 2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .fullFatJoins(isFullFat)
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                                .withPlanNotContaining("limit:", "Nested Loop")
                                .returns("""
                                        k\tv\tbv
                                        3\t10\t1
                                        4\t10\t1
                                        """);

                        assertQuery("SELECT a_tail.k, a_tail.v, b.v bv FROM a_tail LEFT JOIN b ON a_tail.v > b.v WHERE a_tail.k = b.k AND a_tail.x > 0 LIMIT -2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .fullFatJoins(isFullFat)
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "tail-window: true")
                                .withPlanNotContaining("limit:", "Nested Loop")
                                .returns("""
                                        k\tv\tbv
                                        3\t10\t1
                                        4\t10\t1
                                        """);

                        // Trailing UNNEST after implied-key LEFT JOIN must not attach fan-out limit.
                        assertQuery("SELECT a_unnest.k, u.e FROM a_unnest LEFT JOIN b ON a_unnest.v > b.v, UNNEST(a_unnest.arr) u(e) WHERE a_unnest.k = b.k AND a_unnest.x > 0 LIMIT -2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .fullFatJoins(isFullFat)
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "tail-window: true")
                                .withPlanNotContaining("fan-out limit:", "limit:", "Nested Loop")
                                .returns("""
                                        k\te
                                        3\t10.0
                                        3\t20.0
                                        """);

                        assertQuery("SELECT a_tail.k, u.e FROM a_tail LEFT JOIN b ON a_tail.v > b.v, UNNEST(a_tail.arr) u(e) WHERE a_tail.k = b.k AND a_tail.x > 0 LIMIT -2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .fullFatJoins(isFullFat)
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "tail-window: true")
                                .withPlanNotContaining("fan-out limit:", "limit:", "Nested Loop")
                                .returns("""
                                        k\te
                                        3\t10.0
                                        4\t20.0
                                        """);

                        // NULL-key implied-key LEFT JOIN with positive and negative LIMIT.
                        assertQuery("SELECT a_null.k, a_null.v, b.v bv FROM a_null LEFT JOIN b ON a_null.v > b.v WHERE a_null.k = b.k AND a_null.x > 0 LIMIT 2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .fullFatJoins(isFullFat)
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                                .withPlanNotContaining("limit:", "Nested Loop")
                                .returns("""
                                        k\tv\tbv
                                        null\t0\tnull
                                        3\t10\t1
                                        """);

                        assertQuery("SELECT a_null.k, a_null.v, b.v bv FROM a_null LEFT JOIN b ON a_null.v > b.v WHERE a_null.k = b.k AND a_null.x > 0 LIMIT -2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .fullFatJoins(isFullFat)
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "tail-window: true")
                                .withPlanNotContaining("limit:", "Nested Loop")
                                .returns("""
                                        k\tv\tbv
                                        null\t0\tnull
                                        3\t10\t1
                                        """);
                    }
                }

                // Control: a regular (non-implied-key) LEFT JOIN without post-join WHERE still keeps scan limit.
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertQuery("SELECT a.k, a.v, b.v bv FROM a LEFT JOIN b ON a.k = b.k WHERE a.x > 0 LIMIT 2")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Hash Left Outer Join Light", "limit: 2")
                        .withPlanNotContaining("impliedKey")
                        .returns("""
                                k\tv\tbv
                                1\t10\tnull
                                2\t10\tnull
                                """);
            } finally {
                sqlExecutionContext.setJitMode(savedJitMode);
            }
        });
    }

    @Test
    public void testLimitScanPushdownBlockedOnImpliedKeyLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_lim (x INT, w INT)");
            // First two rows pass a.x > 0 but are dropped by implied-key LEFT JOIN; next four survive.
            execute("INSERT INTO a_lim VALUES (1, 1), (2, 7), (3, null), (4, null), (5, null), (6, null)");
            execute("CREATE TABLE a_lim_rev (x INT, w INT)");
            // Last two rows pass a.x > 0 but are dropped by implied-key LEFT JOIN; first four survive.
            execute("INSERT INTO a_lim_rev VALUES (1, null), (2, null), (3, null), (4, null), (5, 1), (6, 7)");
            execute("CREATE TABLE b (k INT, u INT)");
            execute("INSERT INTO b VALUES (1, 2), (7, 3)");

            assertQuery("SELECT a.x, a.w, b.k FROM a_lim a LEFT JOIN b ON b.u > 4 WHERE a.x > 0 AND a.w = b.k LIMIT 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .sizeMayVary()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "filter: 0<x")
                    .withPlanNotContaining("limit: 2")
                    .returns("""
                            x\tw\tk
                            3\tnull\tnull
                            4\tnull\tnull
                            """);

            assertQuery("SELECT a.x, a.w, b.k FROM a_lim_rev a LEFT JOIN b ON b.u > 4 WHERE a.x > 0 AND a.w = b.k LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .sizeMayVary()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "tail-window: true")
                    .withPlanNotContaining("limit: 2")
                    .returns("""
                            x\tw\tk
                            3\tnull\tnull
                            4\tnull\tnull
                            """);

            // UNNEST + implied-key LEFT JOIN must not push a fan-out negative LIMIT into the master scan.
            execute("CREATE TABLE a_arr (x INT, w INT, arr DOUBLE[])");
            execute("INSERT INTO a_arr VALUES"
                    + " (1, null, ARRAY[1.0, 2.0]),"
                    + " (2, null, ARRAY[3.0]),"
                    + " (3, 1, ARRAY[4.0, 5.0]),"
                    + " (4, 7, ARRAY[6.0, 7.0])");
            assertQuery("""
                    SELECT a.x, a.w, u.v, b.k
                    FROM a_arr a
                    CROSS JOIN UNNEST(a.arr) u(v)
                    LEFT JOIN b ON b.u > 4
                    WHERE a.x > 0 AND a.w = b.k
                    LIMIT -2
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .sizeMayVary()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "tail-window: true")
                    .withPlanNotContaining("fan-out limit:")
                    .returns("""
                            x\tw\tv\tk
                            1\tnull\t2.0\tnull
                            2\tnull\t3.0\tnull
                            """);
        });
    }

    @Test
    public void testMemoryTrackerLimitAndCleanup() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 16 * 1024);
            executeWithoutQueryMemoryLimit("CREATE TABLE big_a AS (SELECT (x % 500)::INT x, CASE WHEN x % 7 = 0 THEN null ELSE (x % 40_000)::INT END w FROM long_sequence(40_000))");
            executeWithoutQueryMemoryLimit("CREATE TABLE big_b AS (SELECT (x % 500)::INT x, CASE WHEN x % 7 = 0 THEN null ELSE (x % 40_000)::INT END k, (x % 100)::INT u FROM long_sequence(40_000))");
            executeWithoutQueryMemoryLimit("CREATE TABLE big_c AS (SELECT CASE WHEN x = 1 THEN null ELSE x::INT END k FROM long_sequence(40_000))");
            executeWithoutQueryMemoryLimit("CREATE TABLE small_a (x INT, w INT)");
            executeWithoutQueryMemoryLimit("INSERT INTO small_a VALUES (5, 1), (0, null)");
            executeWithoutQueryMemoryLimit("CREATE TABLE small_b (x INT, k INT, u INT)");
            executeWithoutQueryMemoryLimit("INSERT INTO small_b VALUES (2, 1, 1), (0, null, 9)");
            executeWithoutQueryMemoryLimit("CREATE TABLE small_c (k INT)");
            executeWithoutQueryMemoryLimit("INSERT INTO small_c VALUES (1), (null)");

            final String[] joinKeywords = {"LEFT", "RIGHT", "FULL"};
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String kw : joinKeywords) {
                    final String bigSql = "SELECT big_a.x, big_b.x FROM big_a " + kw + " JOIN big_b ON big_b.x > 1 JOIN big_c ON big_a.w = big_c.k AND big_b.k = big_c.k";
                    try (RecordCursorFactory factory = compile(bigSql, isFullFat)) {
                        assertPlanContains(factory, "impliedKey: true");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // consume until query memory limit trips
                            }
                            Assert.fail("Expected CairoException memory limit breach for fullFat=" + isFullFat + " join=" + kw);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "memory");
                        }
                    }

                    // Verify engine stays healthy and small query succeeds cleanly afterward.
                    final String smallSql = "SELECT small_a.x ax, small_b.x bx FROM small_a " + kw + " JOIN small_b ON small_a.x > small_b.u JOIN small_c ON small_a.w = small_c.k AND small_b.k = small_c.k ORDER BY 1, 2";
                    assertQuery(smallSql)
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .returns(switch (kw) {
                                case "LEFT" -> "ax\tbx\n0\tnull\n5\t2\n";
                                case "RIGHT" -> "ax\tbx\nnull\t0\n5\t2\n";
                                default -> "ax\tbx\nnull\t0\n0\tnull\n5\t2\n";
                            });
                }
            }
        });
    }

    @Test
    public void testMultiColumnImpliedKeysAndSharedColumnAliasing() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w1 INT, w2 INT)");
            execute("INSERT INTO a VALUES (10, 1, 2), (0, 1, null), (0, null, 2), (0, null, null), (10, null, null)");
            execute("CREATE TABLE b (x INT, k1 INT, k2 INT, u INT)");
            execute("INSERT INTO b VALUES (1, 1, 2, 5), (2, null, null, 5), (3, null, null, 20), (4, 1, null, 20)");
            execute("CREATE TABLE c (k1 INT, k2 INT)");
            execute("INSERT INTO c VALUES (1, 2), (1, null), (null, 2), (null, null)");

            // Two-column implied key: partial-NULL rows (1, null) and (null, 2) must NOT emit
            // NULL-extended rows because (1, null) != (null, null).
            final String multiKeySql = """
                    SELECT a.x ax, a.w1 aw1, a.w2 aw2, b.x bx, b.k1 bk1, b.k2 bk2
                    FROM a
                    FULL JOIN b ON a.x > b.u
                    JOIN c ON a.w1 = c.k1 AND b.k1 = c.k1 AND a.w2 = c.k2 AND b.k2 = c.k2
                    ORDER BY 1, 2, 3, 4, 5, 6
                    """;
            final String expectedMulti = """
                    ax\taw1\taw2\tbx\tbk1\tbk2
                    null\tnull\tnull\t3\tnull\tnull
                    0\tnull\tnull\tnull\tnull\tnull
                    10\tnull\tnull\t2\tnull\tnull
                    10\t1\t2\t1\t1\t2
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(multiKeySql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns(expectedMulti);
            }

            // Shared-column duplicate equalities: a.w1 = b.k1 AND a.w2 = b.k1 -> second stays filter.
            assertQuery("""
                    SELECT a.x ax, b.x bx
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    WHERE a.w1 = b.k1 AND a.w2 = b.k1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbx
                            0\tnull
                            10\t2
                            """);

            // Shared master column with two slave columns: a.w1 = b.k1 AND a.w1 = b.k2 -> second stays filter.
            // Both a=(0, null, 2) and a=(0, null, null) fail a.x > b.u, NULL-extend b to (null, null),
            // and satisfy a.w1 = null AND a.w1 = null.
            assertQuery("""
                    SELECT a.x ax, b.x bx
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    WHERE a.w1 = b.k1 AND a.w1 = b.k2
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbx
                            0\tnull
                            0\tnull
                            10\t2
                            """);
        });
    }

    @Test
    public void testMultipleRowsInNullKeyBucketAndPartialToTop() throws Exception {
        // Stresses slaveChainCursor / useSlaveCursor continuation across multiple rows in the NULL
        // bucket (some matched by NULL-key master rows, some matched only by non-NULL master rows,
        // some unmatched) and verifies toTop() mid-stream resets all cursor state cleanly.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT)");
            execute("INSERT INTO a VALUES (10, 1), (10, 1), (6, null), (0, null)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("INSERT INTO b VALUES (1, 1, 2), (2, 1, 20), (3, 1, 4), (4, null, 5), (5, null, 8), (6, null, 20), (7, null, 25), (8, null, 3)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (null)");

            final String expectedFull = """
                    ax\tbx
                    null\t6
                    null\t7
                    0\tnull
                    6\t4
                    6\t8
                    10\t1
                    10\t1
                    10\t3
                    10\t3
                    """;

            final String sql = """
                    SELECT a.x ax, b.x bx
                    FROM a
                    FULL JOIN b ON a.x > b.u
                    JOIN c ON a.w = c.k AND b.k = c.k
                    ORDER BY 1, 2
                    """;

            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(sql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns(expectedFull);

                // Partial read stopping inside Phase 2 (after 1 row) and inside Phase 3 (after 7 rows),
                // then toTop() and full read.
                final String unorderedSql = """
                        SELECT a.x ax, b.x bx
                        FROM a
                        FULL JOIN b ON a.x > b.u
                        JOIN c ON a.w = c.k AND b.k = c.k
                        """;
                try (RecordCursorFactory factory = compile(unorderedSql, isFullFat)) {
                    assertPlanContains(factory, "impliedKey: true");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int stopAt : new int[]{1, 3, 7}) {
                            int count = 0;
                            while (count < stopAt && cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(stopAt, count);
                            cursor.toTop();
                        }
                        int fullCount = 0;
                        while (cursor.hasNext()) {
                            fullCount++;
                        }
                        Assert.assertEquals(9, fullCount);
                        // Extra hasNext() after Phase 3 exhaustion must remain idempotently false.
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testOnFilterModesLightAndFullFat() throws Exception {
        // Exercises slave-only, master-only, correlated, constant true, constant false, and
        // random/non-deterministic ON clauses across LEFT, RIGHT, and FULL in Light and Full-fat.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT)");
            execute("INSERT INTO a VALUES (1, 1), (5, null), (10, null)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("INSERT INTO b VALUES (2, 1, 0), (3, null, 6), (0, null, 20)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (null)");

            final String[][] cases = {
                    // {onClause, expectedLeft, expectedRight, expectedFull}
                    {
                            "b.x > 1",
                            "ax\tbx\n1\t2\n5\t3\n10\t3\n",
                            "ax\tbx\nnull\t0\n1\t2\n5\t3\n10\t3\n",
                            "ax\tbx\nnull\t0\n1\t2\n5\t3\n10\t3\n",
                    },
                    {
                            "b.x > 100",
                            "ax\tbx\n5\tnull\n10\tnull\n",
                            "ax\tbx\nnull\t0\nnull\t3\n",
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                    },
                    {
                            "a.x > 6",
                            "ax\tbx\n5\tnull\n10\t0\n10\t3\n",
                            "ax\tbx\n10\t0\n10\t3\n",
                            "ax\tbx\n5\tnull\n10\t0\n10\t3\n",
                    },
                    {
                            "a.x > 100",
                            "ax\tbx\n5\tnull\n10\tnull\n",
                            "ax\tbx\nnull\t0\nnull\t3\n",
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                    },
                    {
                            "a.x > b.u",
                            "ax\tbx\n1\t2\n10\t3\n",
                            "ax\tbx\nnull\t0\n1\t2\n10\t3\n",
                            "ax\tbx\nnull\t0\n1\t2\n10\t3\n",
                    },
                    {
                            "true",
                            "ax\tbx\n1\t2\n5\t0\n5\t3\n10\t0\n10\t3\n",
                            "ax\tbx\n1\t2\n5\t0\n5\t3\n10\t0\n10\t3\n",
                            "ax\tbx\n1\t2\n5\t0\n5\t3\n10\t0\n10\t3\n",
                    },
                    {
                            "false",
                            "ax\tbx\n5\tnull\n10\tnull\n",
                            "ax\tbx\nnull\t0\nnull\t3\n",
                            "ax\tbx\nnull\t0\nnull\t3\n5\tnull\n10\tnull\n",
                    },
                    {
                            // non-deterministic (rnd_int(0, 1, 0) * 0 always returns 0, disabling master/slave-only shortcuts)
                            "a.x > b.u + rnd_int(0, 1, 0) * 0",
                            "ax\tbx\n1\t2\n10\t3\n",
                            "ax\tbx\nnull\t0\n1\t2\n10\t3\n",
                            "ax\tbx\nnull\t0\n1\t2\n10\t3\n",
                    },
            };

            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String[] tc : cases) {
                    final String on = tc[0];
                    assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON " + on + " JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns(tc[1]);
                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON " + on + " JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns(tc[2]);
                    assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON " + on + " JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .withPlanNotContaining("Nested Loop")
                            .returns(tc[3]);
                }
            }
        });
    }

    @Test
    public void testOptimiserEdgeBranchesAndCursorShortcuts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT, w2 INT, wd DOUBLE)");
            execute("INSERT INTO a VALUES (10, 1, 2, -0.0), (5, 5, 2, 0.0), (0, null, null, 0.0)");
            execute("CREATE TABLE b (x INT, k INT, k2 INT, kd DOUBLE, u INT)");
            execute("INSERT INTO b VALUES (2, 1, 2, 0.0, 1), (0, null, null, -0.0, 20)");
            execute("CREATE TABLE b2 (x INT, kl LONG, u INT)");
            execute("INSERT INTO b2 VALUES (2, 1L, 1)");
            execute("CREATE TABLE c (k INT, k2 INT, kl LONG)");
            execute("INSERT INTO c VALUES (1, 2, 1L), (5, 2, 5L), (null, null, null)");
            execute("CREATE TABLE d (y INT, v INT)");
            execute("INSERT INTO d VALUES (10, 1), (5, 2), (99, 3)");
            execute("CREATE TABLE e (z INT, w INT)");
            execute("INSERT INTO e VALUES (10, 1), (5, 5)");

            // 1. Master-only ON where a non-NULL-key master row (10, 1) passes a.x > 6 while
            //    unmatched NULL-key slave row b=(0, null) is NOT in matchIdsMap: Phase 3 checks
            //    !masterHasAnyFilterMatch and suppresses NULL-extension for b=(0, null).
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT a.x ax, b.x bx
                        FROM a
                        RIGHT JOIN b ON a.x > 6
                        JOIN c ON a.w = c.k AND b.k = c.k
                        ORDER BY 1, 2
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns("""
                                ax\tbx
                                10\t2
                                """);

                // 2. isKnownEmpty master (WHERE false -> EmptyTableRecordCursorFactory) skips slave map build.
                assertQuery("""
                        SELECT m.x ax, b.x bx
                        FROM (SELECT x, w FROM a WHERE false) m
                        LEFT JOIN b ON m.x > b.u
                        JOIN c ON m.w = c.k AND b.k = c.k
                        ORDER BY 1, 2
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\n");

                // 3. Regular (non-implied-key) FULL JOIN with filter in Light & Full-fat still works cleanly.
                assertQuery("""
                        SELECT a.x ax, b.x bx
                        FROM a
                        FULL JOIN b ON a.w = b.k AND a.x > b.u
                        ORDER BY 1, 2
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withPlanNotContaining("impliedKey", "Nested Loop")
                        .returns("""
                                ax\tbx
                                null\t0
                                0\tnull
                                5\tnull
                                10\t2
                                """);
            }

            // 4. 3-arg functions in ON clause (coalesce(x, y, z)) exercise isSideOnlyExpression's args loop
            //    for master-only, slave-only, and correlated filters.
            assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON coalesce(a.x, a.w, 0) > 6 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("impliedKey: true")
                    .returns("ax\tbx\n0\tnull\n10\t2\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON coalesce(b.x, b.u, 0) > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("impliedKey: true")
                    .returns("ax\tbx\nnull\t0\n10\t2\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON coalesce(a.x, b.u, 0) > 6 AND a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("impliedKey: true")
                    .returns("ax\tbx\nnull\t0\n0\tnull\n10\t2\n");

            // 5. UUID with lo == Numbers.LONG_NULL and hi != Numbers.LONG_NULL is NOT NULL.
            execute("CREATE TABLE ua (x INT, w UUID)");
            execute("INSERT INTO ua VALUES (0, '00000000-0000-0000-8000-000000000000'::UUID), (0, null)");
            execute("CREATE TABLE ub (x INT, k UUID, u INT)");
            execute("INSERT INTO ub VALUES (1, '00000000-0000-0000-8000-000000000000'::UUID, 5), (2, null, 5)");
            execute("CREATE TABLE uc (k UUID)");
            execute("INSERT INTO uc VALUES ('00000000-0000-0000-8000-000000000000'::UUID), (null)");
            assertQuery("SELECT ua.x ax, ub.x bx FROM ua FULL JOIN ub ON ua.x > ub.u JOIN uc ON ua.w = uc.k AND ub.k = uc.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("impliedKey: true")
                    .returns("""
                            ax\tbx
                            null\t2
                            0\tnull
                            """);

            // 6. Multi-column implied keys emitted across a NULL-rejected RIGHT JOIN d: exercises
            //    tempExprs swap-removal for both tempExprIdx != last and tempExprIdx == last.
            assertQuery("""
                    SELECT a.x ax, b.x bx, d.y dy
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    RIGHT JOIN d ON d.y = a.x
                    JOIN c ON a.w = c.k AND b.k = c.k AND a.w2 = c.k2 AND b.k2 = c.k2
                    WHERE a.x > 0
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbx\tdy
                            10\t2\t10
                            """);

            // 7. Same-table equality a.x = a.w in parsedWhere behind RIGHT JOIN d (exercises lhi == rhi).
            assertQuery("""
                    SELECT a.x ax, b.x bx, d.y dy
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    RIGHT JOIN d ON d.y = a.x
                    WHERE a.x = a.w AND a.w = b.k AND a.x > 0
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .returns("ax\tbx\tdy\n");

            // 8. Promoted outer join b alongside un-promoted incompatible-type (INT/LONG) outer join b2
            //    in the same level: keeps b2 in deferredInnerKeyEdges and loneDeferredEmittedKeySlaves
            //    while removing b.
            assertQuery("""
                    SELECT a.x ax, b.x bx, b2.x b2x
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    LEFT JOIN b2 ON a.x > b2.u
                    JOIN c ON a.w = c.k AND b.k = c.k AND a.w = c.kl AND b2.kl = c.kl
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "Nested Loop Left Join")
                    .returns("""
                            ax\tbx\tb2x
                            0\tnull\tnull
                            10\t2\t2
                            """);

            // 9. Promoted LEFT JOIN b written after RIGHT JOIN d with an intervening JOIN e (so d is not
            //    b-1) and ON referencing a (not b's key partner e): exercises onRefs.contains(p) and
            //    isLeft && isMasterNullingJoinType(prior).
            assertQuery("""
                    SELECT a.x ax, d.y dy, e.w ew, b.x bx
                    FROM a
                    RIGHT JOIN d ON d.y = a.x
                    JOIN e ON e.z = a.x
                    LEFT JOIN b ON a.x > b.u
                    JOIN c ON e.w = c.k AND b.k = c.k
                    ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tdy\tew\tbx
                            10\t10\t1\t2
                            """);

            // 10. LATERAL subquery with outer reference and implied-key outer join inside the lateral body
            //     (exercises hasLateralOuterRef = true).
            assertQuery("""
                    SELECT d.y dy, lat.ax, lat.bx
                    FROM d
                    CROSS JOIN LATERAL (
                        SELECT a.x ax, b.x bx
                        FROM a
                        LEFT JOIN b ON a.x > b.u
                        JOIN c ON a.w = c.k AND b.k = c.k
                        WHERE a.x = d.y
                    ) lat
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("impliedKey: true")
                    .returns("""
                            dy\tax\tbx
                            10\t10\t2
                            """);

            // 11. Forward-referencing outer join ON (onRefs > slaveIdx) and forward-referencing earlier
            //     RIGHT JOIN before LEFT JOIN (isForwardReferencingOuterJoin(parent, p)) must skip promotion
            //     and report the normal compilation error rather than cycling or misordering.
            assertQuery("""
                    SELECT a.x, b.x
                    FROM a
                    LEFT JOIN b ON b.u < c.k
                    JOIN c ON a.w = c.k AND b.k = c.k
                    """)
                    .noLeakCheck()
                    .failsWith("Invalid column: c.k");

            assertQuery("""
                    SELECT a.x, d.y, b.x
                    FROM a
                    RIGHT JOIN d ON d.y = c.k
                    LEFT JOIN b ON a.x > b.u
                    JOIN c ON a.w = c.k AND b.k = c.k
                    """)
                    .noLeakCheck()
                    .failsWith("Invalid column: c.k");
        });
    }

    @Test
    public void testOrderingAndBarrierEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT)");
            execute("INSERT INTO a VALUES (4, 1), (5, 2), (0, null)");
            execute("CREATE TABLE d (y INT, v INT, w INT)");
            execute("INSERT INTO d VALUES (4, 3, 1), (9, 1, null)");
            execute("CREATE TABLE b (x INT, k INT, u INT)");
            execute("INSERT INTO b VALUES (2, 1, 2), (0, null, 8), (3, null, 1)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (2), (null)");

            // 1. Promoted LEFT JOIN written AFTER RIGHT JOIN d: d must stay ahead of b.
            assertQuery("""
                    SELECT a.x ax, d.y dy, b.x bx, c.k ck
                    FROM a
                    RIGHT JOIN d ON d.y = a.x
                    LEFT JOIN b ON b.x > 1
                    JOIN c ON a.w = c.k AND b.k = c.k
                    ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tdy\tbx\tck
                            null\t9\t3\tnull
                            4\t4\t2\t1
                            """);

            // 2. Promoted LEFT JOIN whose ON filter reads table d (not the implied-key partner a),
            // and vice versa (implied-key partner d, ON reads a).
            assertQuery("""
                    SELECT a.x ax, d.v dv, b.x bx
                    FROM a
                    JOIN d ON d.y = a.x
                    LEFT JOIN b ON d.v > b.u
                    JOIN c ON a.w = c.k AND b.k = c.k
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tdv\tbx
                            4\t3\t2
                            """);

            assertQuery("""
                    SELECT a.x ax, d.w dw, b.x bx
                    FROM a
                    JOIN d ON d.y = a.x
                    LEFT JOIN b ON a.x > b.u
                    JOIN c ON d.w = c.k AND b.k = c.k
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tdw\tbx
                            4\t1\t2
                            """);

            // 3. LEFT JOIN before a NULL-rejected RIGHT JOIN d: promoted with impliedKey: true.
            assertQuery("""
                    SELECT a.x ax, b.x bx, d.y dy
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    RIGHT JOIN d ON d.y = a.x
                    WHERE a.w = b.k AND a.x > 0
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbx\tdy
                            4\t2\t4
                            """);

            // 4. LEFT JOIN before an UN-REJECTED RIGHT JOIN d with direct WHERE a.w = b.k: stays Nested Loop.
            assertQuery("""
                    SELECT a.x ax, b.x bx, d.y dy
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    RIGHT JOIN d ON d.y = a.x
                    WHERE a.w = b.k
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Nested Loop Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbx\tdy
                            null\tnull\t9
                            4\t2\t4
                            """);

            // 5. Implied-key RIGHT/FULL JOIN with isRewindRecomputing() master (StreamGroupBy over
            // designated timestamp) and correlated ON clause, plus a movable keyless LEFT JOIN before it.
            execute("CREATE TABLE a_ts (x INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_ts VALUES (4, 1, '2025-01-01T00:01:00Z'), (5, 2, '2025-01-01T00:02:00Z'), (0, null, '2025-01-01T00:03:00Z')");
            execute("CREATE TABLE e (z INT)");
            execute("INSERT INTO e VALUES (1), (2)");
            assertQuery("""
                    SELECT m.mx, e.z, b.x bx
                    FROM (SELECT ts, x mx, w mw FROM a_ts GROUP BY ts, x, w) m
                    LEFT JOIN e ON e.z > 0
                    RIGHT JOIN b ON m.mx > b.u
                    JOIN c ON m.mw = c.k AND b.k = c.k
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                    .returns("""
                            mx\tz\tbx
                            null\tnull\t0
                            4\t1\t2
                            4\t2\t2
                            """);

            assertQuery("""
                    SELECT m.mx, b.x bx
                    FROM (SELECT ts, x mx, w mw FROM a_ts GROUP BY ts, x, w) m
                    FULL JOIN b ON m.mx > b.u
                    JOIN c ON m.mw = c.k AND b.k = c.k
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            mx\tbx
                            null\t0
                            0\tnull
                            4\t2
                            """);

            // 6. Master-nulling joins (non-equi RIGHT, FULL + CROSS, SPLICE) ahead of implied-key LEFT joins:
            // OuterJoinOrderingEdges must keep every preceding master-nulling join ahead of every later
            // implied-key LEFT join, including across intervening INNER/CROSS joins and expression parents.
            execute("CREATE TABLE r_ord (y INT, v INT)");
            execute("INSERT INTO r_ord VALUES (0, 20), (5, 30)");
            execute("CREATE TABLE r_full (y INT, v INT)");
            execute("INSERT INTO r_full VALUES (0, 20), (4, 30), (9, 40)");
            execute("CREATE TABLE m_ord (k INT, tag INT)");
            execute("INSERT INTO m_ord VALUES (1, 100), (null, 200)");
            execute("CREATE TABLE l1_ord (x INT, k INT)");
            execute("INSERT INTO l1_ord VALUES (2, 1), (3, null), (0, null)");
            execute("CREATE TABLE l2_ord (z INT, k INT)");
            execute("INSERT INTO l2_ord VALUES (7, 1), (8, null)");
            execute("CREATE TABLE u_ord (z INT)");
            execute("INSERT INTO u_ord VALUES (50)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";

                // 6a. Non-equi RIGHT JOIN + intervening INNER JOIN + implied-key LEFT JOIN.
                assertQuery("""
                        SELECT a.x ax, r_ord.y ry, m_ord.tag mtag, l1_ord.x l1x
                        FROM a
                        RIGHT JOIN r_ord ON r_ord.y > a.x
                        JOIN m_ord ON m_ord.k = a.w
                        LEFT JOIN l1_ord ON l1_ord.x > 1
                        WHERE l1_ord.k = a.w
                        ORDER BY 1, 2, 3, 4
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("Nested Loop Right Join", "Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\try\tmtag\tl1x
                                null\t0\t200\t3
                                0\t5\t200\t3
                                4\t5\t100\t2
                                """);

                // 6b. FULL JOIN (with unmatched slave row y=9) + intervening CROSS JOIN + two chained implied-key
                // LEFT JOINs (exercises saveJoinContexts() alongside OuterJoinOrderingEdges).
                assertQuery("""
                        SELECT a.x ax, r_full.y ry, u_ord.z uz, l1_ord.x l1x, l2_ord.z l2z
                        FROM a
                        FULL JOIN r_full ON r_full.y = a.x
                        CROSS JOIN u_ord
                        LEFT JOIN l1_ord ON l1_ord.x > 1
                        LEFT JOIN l2_ord ON l2_ord.z > 0
                        WHERE l1_ord.k = a.w AND l2_ord.k = a.w
                        ORDER BY 1, 2, 3, 4, 5
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("Hash Full Outer Join" + modeSuffix, "Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\try\tuz\tl1x\tl2z
                                null\t9\t50\t3\t8
                                0\t0\t50\t3\t8
                                4\t4\t50\t2\t7
                                """);

                // 6c. Non-equi RIGHT JOIN + implied-key LEFT JOIN + trailing LEFT JOIN reading r_ord in its ON filter
                // (exercises constrainOuterJoinsAfterExpressionParents() -> collectAncestors() seeing the in-force edge).
                assertQuery("""
                        SELECT a.x ax, r_ord.y ry, l1_ord.x l1x, l2_ord.z l2z
                        FROM a
                        RIGHT JOIN r_ord ON r_ord.y > a.x
                        LEFT JOIN l1_ord ON l1_ord.x > 1
                        LEFT JOIN l2_ord ON l2_ord.k = l1_ord.k AND l2_ord.z > r_ord.y
                        WHERE l1_ord.k = a.w
                        ORDER BY 1, 2, 3, 4
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("Nested Loop Right Join", "Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\try\tl1x\tl2z
                                null\t0\t3\t8
                                0\t5\t3\t8
                                4\t5\t2\t7
                                """);
            }

            // 6d. SPLICE JOIN ahead of an implied-key LEFT JOIN (unmatched leading SPLICE row has NULL a_ts.w).
            execute("CREATE TABLE s_ts (y INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO s_ts VALUES (20, '2025-01-01T00:00:00Z'), (10, '2025-01-01T00:01:00Z')");
            assertQuery("""
                    SELECT a_ts.x ax, s_ts.y sy, l1_ord.x l1x
                    FROM a_ts
                    SPLICE JOIN s_ts
                    LEFT JOIN l1_ord ON l1_ord.x > 1
                    WHERE l1_ord.k = a_ts.w
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Splice Join", "Hash Left Outer Join Light", "impliedKey: true")
                    .returns("""
                            ax\tsy\tl1x
                            null\t20\t3
                            0\t10\t3
                            4\t10\t2
                            """);
        });
    }

    @Test
    public void testRandomizedAgainstBruteForceOracle() throws Exception {
        final long seed0 = 0x5EED_8097L;
        final long seed1 = 0xCAFE_BABEL;
        final Rnd rnd = new Rnd(seed0, seed1);
        final String[] joinTypes = {"LEFT", "RIGHT", "FULL"};
        final String[] keyTypes = {"INT", "SHORT", "SYMBOL", "VARCHAR"};

        assertMemoryLeak(() -> {
            for (int iter = 0; iter < 120; iter++) {
                final String joinType = joinTypes[rnd.nextInt(joinTypes.length)];
                final String keyType = keyTypes[rnd.nextInt(keyTypes.length)];
                final boolean isFullFat = rnd.nextBoolean();
                final int onKind = rnd.nextInt(5); // 0=slave-only, 1=master-only, 2=correlated, 3=true, 4=false
                final int whereKind = rnd.nextInt(4); // 0=none, 1=a.x > 2, 2=b.u > 2, 3=key == sentinel

                final int na = rnd.nextInt(10);
                final int nb = rnd.nextInt(10);
                final int nc = 1 + rnd.nextInt(6);

                final List<RowA> rowsA = new ArrayList<>(na);
                final List<RowB> rowsB = new ArrayList<>(nb);
                final List<String> rowsC = new ArrayList<>(nc);

                execute("DROP TABLE IF EXISTS fa");
                execute("DROP TABLE IF EXISTS fb");
                execute("DROP TABLE IF EXISTS fc");
                execute("CREATE TABLE fa (id INT, x INT, w " + keyType + ")");
                execute("CREATE TABLE fb (id INT, x INT, k " + keyType + ", u INT)");
                execute("CREATE TABLE fc (id INT, k " + keyType + ")");

                if (na > 0) {
                    final StringBuilder sb = new StringBuilder("INSERT INTO fa VALUES ");
                    for (int i = 0; i < na; i++) {
                        final int x = rnd.nextInt(8);
                        final String k = randomKey(rnd, keyType);
                        rowsA.add(new RowA(i, x, k));
                        if (i > 0) {
                            sb.append(", ");
                        }
                        sb.append('(').append(i).append(", ").append(x).append(", ").append(toSqlLiteral(k, keyType)).append(')');
                    }
                    execute(sb.toString());
                }

                if (nb > 0) {
                    final StringBuilder sb = new StringBuilder("INSERT INTO fb VALUES ");
                    for (int i = 0; i < nb; i++) {
                        final int x = rnd.nextInt(8);
                        final int u = rnd.nextInt(8);
                        final String k = randomKey(rnd, keyType);
                        rowsB.add(new RowB(i, x, k, u));
                        if (i > 0) {
                            sb.append(", ");
                        }
                        sb.append('(').append(i).append(", ").append(x).append(", ").append(toSqlLiteral(k, keyType)).append(", ").append(u).append(')');
                    }
                    execute(sb.toString());
                }

                {
                    final StringBuilder sb = new StringBuilder("INSERT INTO fc VALUES ");
                    for (int i = 0; i < nc; i++) {
                        final String k = (i == 0) ? nullSentinel(keyType) : randomKey(rnd, keyType);
                        rowsC.add(k);
                        if (i > 0) {
                            sb.append(", ");
                        }
                        sb.append('(').append(i).append(", ").append(toSqlLiteral(k, keyType)).append(')');
                    }
                    execute(sb.toString());
                }

                final String onClause = switch (onKind) {
                    case 0 -> "fb.x > 3";
                    case 1 -> "fa.x > 3";
                    case 2 -> "fa.x > fb.u";
                    case 3 -> "true";
                    default -> "false";
                };
                final String whereClause = switch (whereKind) {
                    case 1 -> " WHERE fa.x > 2";
                    case 2 -> " WHERE fb.u > 2";
                    case 3 -> keyType.equals("SHORT") ? " WHERE fa.w = 0::SHORT" : " WHERE fa.w IS NULL";
                    default -> "";
                };

                final String sql = "SELECT fa.id aid, fb.id bid, fc.id cid FROM fa " + joinType + " JOIN fb ON " + onClause
                        + " JOIN fc ON fa.w = fc.k AND fb.k = fc.k" + whereClause + " ORDER BY 1, 2, 3";

                final String expected = bruteForceOracle(rowsA, rowsB, rowsC, joinType, keyType, onKind, whereKind);
                try {
                    assertQuery(sql)
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withPlanNotContaining("Nested Loop")
                            .returns(expected);
                } catch (Throwable t) {
                    throw new AssertionError(
                            "Mismatch at iter=" + iter + " seed0=" + seed0 + " seed1=" + seed1
                                    + " joinType=" + joinType + " keyType=" + keyType + " fullFat=" + isFullFat
                                    + " onKind=" + onKind + " whereKind=" + whereKind + " sql=" + sql,
                            t
                    );
                }
            }
        });
    }

    @Test
    public void testSqlContextsSubqueryCteUnionLimitAndWal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO a VALUES (10, null, '2025-01-01T00:02:00Z'), (1, 1, '2025-01-01T00:01:00Z'), (0, null, '2025-01-01T00:03:00Z')");
            execute("CREATE TABLE b (x INT, k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO b VALUES (0, null, 20, '2025-01-01T00:02:00Z'), (2, 1, 0, '2025-01-01T00:01:00Z'), (3, null, 5, '2025-01-01T00:03:00Z')");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (null)");
            drainWalQueue();

            // CTE + UNION ALL + negative LIMIT
            assertQuery("""
                    WITH j AS (
                        SELECT a.x ax, b.x bx
                        FROM a
                        FULL JOIN b ON a.x > b.u
                        JOIN c ON a.w = c.k AND b.k = c.k
                    )
                    SELECT ax, bx FROM (
                        SELECT ax, bx FROM j
                        UNION ALL
                        SELECT ax, bx FROM j WHERE ax = 1
                    )
                    ORDER BY 1, 2
                    LIMIT -3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbx
                            1\t2
                            1\t2
                            10\t3
                            """);

            // GROUP BY over implied-key outer join
            assertQuery("""
                    SELECT c.k ck, count() cnt
                    FROM a
                    FULL JOIN b ON a.x > b.u
                    JOIN c ON a.w = c.k AND b.k = c.k
                    GROUP BY c.k
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ck\tcnt
                            null\t3
                            1\t1
                            """);

            // Subquery wrapper + LATERAL join in same query
            assertQuery("""
                    SELECT sub.ax, sub.bx, lat.v
                    FROM (
                        SELECT a.x ax, b.x bx
                        FROM a
                        LEFT JOIN b ON a.x > b.u
                        JOIN c ON a.w = c.k AND b.k = c.k
                    ) sub
                    CROSS JOIN LATERAL (SELECT coalesce(sub.ax, -1) + coalesce(sub.bx, -1) v) lat
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbx\tv
                            0\tnull\t-1
                            1\t2\t3
                            10\t3\t13
                            """);
        });
    }

    @Test
    public void testTransitiveFilterGuardOnMixedTimestampPrecisions() throws Exception {
        // Pins SqlOptimiser.mayBeTimestampPrecisionMismatch() inside addTransitiveFilters().
        // Cloning a constant equality across a TIMESTAMP / TIMESTAMP_NS boundary causes:
        //   1. Silent lost rows (INNER/RIGHT/subquery) or wrong NULL-padded rows (LEFT) for numeric
        //      epoch literals (LONG/INT) and INT8/LONG bind variables (1000x unit shift, JIT ON & OFF).
        //   2. Silent lost / wrong NULL-padded rows for uncast sub-microsecond ISO strings under JIT.
        //   3. ImplicitCastException for in-range ::TIMESTAMP_NS filters when the TIMESTAMP table has
        //      any out-of-range row, and for out-of-range TIMESTAMP filters in either cast/uncast form.
        //   4. The same failures when either or both join columns come from virtual / GROUP BY / CTE
        //      subqueries (where getQueryColumnType() alone returns -1).
        // Also pins the positive control: same-precision TIMESTAMP/TIMESTAMP_NS joins (including
        // single-level virtual TIMESTAMP expressions like dateadd) still push transitive filters.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w TIMESTAMP)");
            execute("INSERT INTO a VALUES "
                    + "(1, '2024-01-01T00:00:00.000000Z'), "
                    + "(2, '2024-01-02T00:00:00.000000Z'), "
                    + "(3, NULL)");
            execute("CREATE TABLE a2 (y INT, w TIMESTAMP)");
            execute("INSERT INTO a2 VALUES "
                    + "(10, '2024-01-01T00:00:00.000000Z'), "
                    + "(20, '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE a_oor (x INT, w TIMESTAMP)");
            execute("INSERT INTO a_oor VALUES "
                    + "(1, '2024-01-01T00:00:00.000000Z'), "
                    + "(5, '2500-01-01T00:00:00.000000Z'), "
                    + "(10, NULL)");
            execute("CREATE TABLE c (y INT, k TIMESTAMP_NS)");
            execute("INSERT INTO c VALUES "
                    + "(10, '2024-01-01T00:00:00.000000000Z'), "
                    + "(20, '2024-01-02T00:00:00.000000000Z'), "
                    + "(30, NULL)");
            execute("CREATE TABLE c2 (z INT, k TIMESTAMP_NS)");
            execute("INSERT INTO c2 VALUES "
                    + "(100, '2024-01-01T00:00:00.000000000Z'), "
                    + "(200, '2024-01-02T00:00:00.000000000Z')");
            execute("CREATE TABLE a_int (x INT, w TIMESTAMP)");
            execute("INSERT INTO a_int VALUES (1, 1000::TIMESTAMP), (2, 2000::TIMESTAMP)");
            execute("CREATE TABLE c_int (y INT, k TIMESTAMP_NS)");
            execute("INSERT INTO c_int VALUES (10, 1000000::TIMESTAMP_NS), (20, 2000000::TIMESTAMP_NS)");
            execute("CREATE TABLE mixed_self (id INT, w TIMESTAMP, k TIMESTAMP_NS)");
            execute("INSERT INTO mixed_self VALUES (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z')");

            final String expectedRow = "x\ty\tk\n1\t10\t2024-01-01T00:00:00.000000000Z\n";

            // 1. Numeric epoch literals (both directions, JIT ON and JIT OFF)
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);

                // TIMESTAMP -> TIMESTAMP_NS (1704067200000000 us)
                assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k WHERE a.w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k WHERE 1704067200000000 = a.w")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a LEFT JOIN c ON a.w = c.k WHERE a.w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a RIGHT JOIN c ON a.w = c.k WHERE a.w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k AND a.w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT x, y, k FROM (SELECT a.x, a.w, c.y, c.k FROM a JOIN c ON a.w = c.k) WHERE w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a_int.x, c_int.y FROM a_int JOIN c_int ON a_int.w = c_int.k WHERE a_int.w = 1000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: 1000=k", "filter: k=1000")
                        .returns("x\ty\n1\t10\n");

                // TIMESTAMP_NS -> TIMESTAMP (1704067200000000000 ns)
                assertQuery("SELECT a.x, c.y, c.k FROM c JOIN a ON c.k = a.w WHERE c.k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM c LEFT JOIN a ON c.k = a.w WHERE c.k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM c RIGHT JOIN a ON c.k = a.w WHERE c.k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);
                assertQuery("SELECT x, y, k FROM (SELECT a.x, a.w, c.y, c.k FROM c JOIN a ON c.k = a.w) WHERE k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);

                // 2. LONG bind variables ($1, PGWire INT8 path) in both directions
                bindVariableService.clear();
                bindVariableService.setLong(0, 1704067200000000L);
                assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k WHERE a.w = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=$0::long")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a LEFT JOIN c ON a.w = c.k WHERE a.w = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: k=$0::long")
                        .returns(expectedRow);

                bindVariableService.clear();
                bindVariableService.setLong(0, 1704067200000000000L);
                assertQuery("SELECT a.x, c.y, c.k FROM c JOIN a ON c.k = a.w WHERE c.k = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: w=$0::long")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM c LEFT JOIN a ON c.k = a.w WHERE c.k = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: w=$0::long")
                        .returns(expectedRow);
                bindVariableService.clear();
            }

            // 3. Uncast sub-microsecond ISO string on TIMESTAMP under default JIT
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k WHERE a.w = '2024-01-01T00:00:00.000000001Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: 2024-01-01T00:00:00.000000001Z=k", "filter: k=2024-01-01T00:00:00.000000001Z")
                    .returns(expectedRow);
            assertQuery("SELECT a.x, c.y, c.k FROM a LEFT JOIN c ON a.w = c.k WHERE a.w = '2024-01-01T00:00:00.000000001Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: 2024-01-01T00:00:00.000000001Z=k", "filter: k=2024-01-01T00:00:00.000000001Z")
                    .returns(expectedRow);
            assertQuery("SELECT a.x, c.y, c.k FROM a RIGHT JOIN c ON a.w = c.k WHERE a.w = '2024-01-01T00:00:00.000000001Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: 2024-01-01T00:00:00.000000001Z=k", "filter: k=2024-01-01T00:00:00.000000001Z")
                    .returns(expectedRow);

            // 4. In-range ::TIMESTAMP_NS filter joined to TIMESTAMP table with out-of-range row
            assertQuery("SELECT a_oor.x, c.y, c.k FROM c JOIN a_oor ON c.k = a_oor.w WHERE c.k = '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: w=2024-01-01T00:00:00.000000000Z", "filter: 2024-01-01T00:00:00.000000000Z=w")
                    .returns(expectedRow);
            assertQuery("SELECT a_oor.x, c.y, c.k FROM c LEFT JOIN a_oor ON c.k = a_oor.w WHERE c.k = '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: w=2024-01-01T00:00:00.000000000Z", "filter: 2024-01-01T00:00:00.000000000Z=w")
                    .returns(expectedRow);

            // 5. Out-of-range TIMESTAMP constants (cast & uncast) on INNER / LEFT / RIGHT
            assertQuery("SELECT a_oor.x, c.y FROM a_oor JOIN c ON a_oor.w = c.k WHERE a_oor.w = '2500-01-01T00:00:00.000000Z'::TIMESTAMP")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("x\ty\n");
            assertQuery("SELECT a_oor.x, c.y FROM a_oor LEFT JOIN c ON a_oor.w = c.k WHERE a_oor.w = '2500-01-01T00:00:00.000000Z'::TIMESTAMP")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("x\ty\n5\tnull\n");
            assertQuery("SELECT a_oor.x, c.y FROM a_oor JOIN c ON a_oor.w = c.k WHERE a_oor.w = '2500-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("x\ty\n");
            assertQuery("SELECT a_oor.x, c.y FROM a_oor LEFT JOIN c ON a_oor.w = c.k WHERE a_oor.w = '2500-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("x\ty\n5\tnull\n");
            assertQuery("SELECT a_oor.x, c.y FROM a_oor RIGHT JOIN c ON a_oor.w = c.k WHERE a_oor.w = '2500-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("x\ty\n");

            // 6. Virtual / GROUP BY / CTE / subquery pushdown / self-join mixed-precision joins
            assertQuery("SELECT s.x, c.y, c.k FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s JOIN c ON s.w = c.k WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s.x, c.y, c.k FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s LEFT JOIN c ON s.w = c.k WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT a.x, s.y, s.k FROM a JOIN (SELECT y, dateadd('s', 0, k) AS k FROM c) s ON a.w = s.k WHERE a.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s1.x, s2.y, s2.k FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s1 JOIN (SELECT y, dateadd('s', 0, k) AS k FROM c) s2 ON s1.w = s2.k WHERE s1.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s.x, c.y, c.k FROM (SELECT x, min(w) AS w FROM a GROUP BY x) s JOIN c ON s.w = c.k WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT a.x, s.y, s.k FROM a JOIN (SELECT y, min(k) AS k FROM c GROUP BY y) s ON a.w = s.k WHERE a.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s1.x, s2.y, s2.k FROM (SELECT x, min(w) AS w FROM a GROUP BY x) s1 JOIN (SELECT y, min(k) AS k FROM c GROUP BY y) s2 ON s1.w = s2.k WHERE s1.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s.x, c.y FROM (SELECT x, dateadd('s', 0, w) AS w FROM a_oor) s JOIN c ON s.w = c.k WHERE s.w = '2500-01-01T00:00:00.000000Z'::TIMESTAMP")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("x\ty\n");
            assertQuery("SELECT s.y, a_oor.x FROM (SELECT y, dateadd('s', 0, k) AS k FROM c) s JOIN a_oor ON s.k = a_oor.w WHERE s.k = '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("y\tx\n10\t1\n");
            assertQuery("WITH s AS (SELECT x, dateadd('s', 0, w) AS w FROM a) SELECT s.x, c.y, c.k FROM s JOIN c ON s.w = c.k WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT x, y, k FROM (SELECT s.x, s.w, c.y, c.k FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s JOIN c ON s.w = c.k) WHERE w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT t1.id, t2.id FROM mixed_self t1 JOIN mixed_self t2 ON t1.w = t2.k WHERE t1.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns("id\tid1\n1\t1\n");

            // 7. Positive controls: same-precision TIMESTAMP/TIMESTAMP_NS joins (including single-level
            //    virtual TIMESTAMP expressions) still push the transitive filter onto the slave.
            assertQuery("SELECT a.x, a2.y FROM a JOIN a2 ON a.w = a2.w WHERE a.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "Hash\n            Async JIT Filter",
                            "filter: w=1704067200000000L\n                PageFrame\n                    Row forward scan\n                    Frame forward scan on: a2"
                    )
                    .returns("x\ty\n1\t10\n");
            assertQuery("SELECT c.y, c2.z FROM c JOIN c2 ON c.k = c2.k WHERE c.k = 1704067200000000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "Hash\n            Async JIT Filter",
                            "filter: k=1704067200000000000L\n                PageFrame\n                    Row forward scan\n                    Frame forward scan on: c2"
                    )
                    .returns("y\tz\n10\t100\n");
            assertQuery("SELECT s.x, a2.y FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s JOIN a2 ON s.w = a2.w WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "Hash\n            Async JIT Filter",
                            "filter: w=1704067200000000L\n                PageFrame\n                    Row forward scan\n                    Frame forward scan on: a2"
                    )
                    .returns("x\ty\n1\t10\n");
        });
    }

    @Test
    public void testTransitiveFilterGuardOnShortAndIntKeys() throws Exception {
        // Verifies SqlOptimiser.addTransitiveFilters() skips implied-key outer joins.
        // If WHERE a.w = 0::SHORT pushed b.k = 0::SHORT onto b, b=(1, 5::SHORT) would be pruned,
        // making LEFT JOIN b NULL-extend a=(10, 0::SHORT) into (10, 0, null, 0), which would pass
        // a.w = b.k (0 = 0) and return a spurious row!
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, w SHORT)");
            execute("INSERT INTO a VALUES (10, 0::SHORT)");
            execute("CREATE TABLE b (u INT, k SHORT)");
            execute("INSERT INTO b VALUES (1, 5::SHORT)");
            execute("CREATE TABLE c (k SHORT)");
            execute("INSERT INTO c VALUES (0::SHORT)");

            assertQuery("""
                    SELECT a.x ax, a.w aw, b.u bu, b.k bk
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    JOIN c ON a.w = c.k AND b.k = c.k
                    WHERE a.w = 0::SHORT
                    ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\taw\tbu\tbk\n");

            // Same guard for INT keys with WHERE a.w IS NULL / non-null constant
            execute("CREATE TABLE ai (x INT, w INT)");
            execute("INSERT INTO ai VALUES (10, 1)");
            execute("CREATE TABLE bi (u INT, k INT)");
            execute("INSERT INTO bi VALUES (1, 2), (20, null)");
            execute("CREATE TABLE ci (k INT)");
            execute("INSERT INTO ci VALUES (1), (null)");

            // ai=(10,1) matches bi=(1,2) so ai is NOT NULL-extended; bi=(20,null) matches no ai so it IS NULL-extended.
            // WHERE bi.k IS NULL / WHERE ai.w = 1 must not push into bi or ai in a way that alters existence.
            assertQuery("""
                    SELECT ai.x ax, bi.u bu
                    FROM ai
                    FULL JOIN bi ON ai.x > bi.u
                    JOIN ci ON ai.w = ci.k AND bi.k = ci.k
                    WHERE ai.w = 1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbu\n");
        });
    }

    @Test
    public void testVolatileOnFilterMixedNullAndNonNullKeysLightAndFullFat() throws Exception {
        // Exercises the non-shortcut paths (joinKeyMap.size() > 1 and hasAnyNonNullMasterRow == true)
        // in shouldEmitNullExtendedMaster() and shouldEmitUnmatchedSlave(), with multiple rows in the
        // NULL bucket alongside non-NULL buckets. Only the NULL-key pairs can satisfy the ON filter
        // after the clock ticks, so re-evaluating any NULLxNULL pair would silently drop the row.
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            final long oneMinMicros = 60_000_000L;
            // Threshold sits at base + 10_000us: all Phase 2 evaluations see false (ticks 1k..4k),
            // while any re-evaluation on tick >= 11k would flip false -> true.
            final long crossTs = (baseMicros - oneMinMicros) + 10_000L;
            execute("CREATE TABLE a (id INT, k INT, ts TIMESTAMP)");
            execute("INSERT INTO a VALUES "
                    + "(0, null, " + crossTs + "::TIMESTAMP), "
                    + "(1, null, " + crossTs + "::TIMESTAMP), "
                    + "(2, 1, " + (crossTs + 1_000_000L) + "::TIMESTAMP)");
            execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP)");
            execute("INSERT INTO b VALUES "
                    + "(0, null, " + crossTs + "::TIMESTAMP), "
                    + "(1, null, " + crossTs + "::TIMESTAMP), "
                    + "(2, 1, " + (crossTs + 1_000_000L) + "::TIMESTAMP)");

            final AtomicLong onClockCalls = new AtomicLong();
            // Advance by 2_500us per systimestamp() evaluation only: after 4 Phase 2 evaluations
            // (2 NULL a rows x 2 NULL b rows), clock reaches base + 10_000us; any 5th evaluation
            // crosses crossTs (b.ts < systimestamp() - 1m becomes true) and would drop a row.
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public long getMicrosecondTimestamp() {
                    return baseMicros + onClockCalls.incrementAndGet() * 2_500L;
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());

                final String leftSql = "SELECT a.id aid, b.id bid FROM a LEFT JOIN b "
                        + "ON a.id < 2 AND b.id < 2 AND b.ts < dateadd('m', -1, systimestamp()) "
                        + "WHERE a.k = b.k ORDER BY 1, 2";
                final String rightSql = "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b "
                        + "ON a.id < 2 AND b.id < 2 AND b.ts < dateadd('m', -1, systimestamp()) "
                        + "WHERE a.k = b.k ORDER BY 1, 2";
                final String fullSql = "SELECT a.id aid, b.id bid FROM a FULL JOIN b "
                        + "ON a.id < 2 AND b.id < 2 AND b.ts < dateadd('m', -1, systimestamp()) "
                        + "WHERE a.k = b.k ORDER BY 1, 2";

                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String modeSuffix = isFullFat ? "" : " Light";

                    // LEFT: a_0 (2 evals: 2.5k, 5k -> false) + a_1 (2 evals: 7.5k, 10k -> false).
                    // Both must emit NULL-extended without re-probing the NULL bucket (which would see >=12.5k -> true).
                    assertQueryWithEvalCount(leftSql, isFullFat, ctx, "Hash Left Outer Join" + modeSuffix, onClockCalls, 4L, """
                            aid\tbid
                            0\tnull
                            1\tnull
                            """);

                    // RIGHT: Phase 2 runs 4 evals (2.5k..10k -> false). Phase 3 rewinds master, skips NULL a_0/a_1,
                    // tests only non-NULL a_2 (a.id < 2 is false), and emits both NULL-extended slave rows.
                    assertQueryWithEvalCount(rightSql, isFullFat, ctx, "Hash Right Outer Join" + modeSuffix, onClockCalls, 4L, """
                            aid\tbid
                            null\t0
                            null\t1
                            """);

                    // FULL: both master and slave NULL-key rows survive with zero double evaluation.
                    assertQueryWithEvalCount(fullSql, isFullFat, ctx, "Hash Full Outer Join" + modeSuffix, onClockCalls, 4L, """
                            aid\tbid
                            null\t0
                            null\t1
                            0\tnull
                            1\tnull
                            """);

                    // Verify mid-stream toTop() resets hasAnyNonNullMasterRow cleanly across passes.
                    final String unorderedRightSql = "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b "
                            + "ON a.id < 2 AND b.id < 2 AND b.ts < dateadd('m', -1, systimestamp()) "
                            + "WHERE a.k = b.k";
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        compiler.setFullFatJoins(isFullFat);
                        try (RecordCursorFactory factory = select(compiler, unorderedRightSql, ctx)) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                onClockCalls.set(0L);
                                Assert.assertTrue(cursor.hasNext());
                                cursor.toTop();
                                onClockCalls.set(0L);
                                int rows = 0;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(2, rows);
                                Assert.assertEquals(4L, onClockCalls.get());
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testVolatileOnFilterRndNoDroppedRows() throws Exception {
        // Implied-key LEFT/RIGHT/FULL joins with volatile rnd_*() ON predicates must never
        // double-evaluate NULL-sentinel pairs or drop preserved rows across WHERE promotion,
        // later INNER JOIN promotion, JoinKeyFilter chains, all NULL-sentinel key types,
        // and both light and full-fat execution modes.
        assertMemoryLeak(() -> {
            final String[][] typeSpecs = {
                    {"INT", "null"},
                    {"VARCHAR", "null"},
                    {"BYTE", "0::BYTE"},
                    {"SHORT", "0::SHORT"},
                    {"CHAR", "0::CHAR"},
                    {"BOOLEAN", "false"},
            };
            final String[] joinTypes = {"LEFT", "RIGHT", "FULL"};
            final String[] onPredicates = {"rnd_boolean()", "rnd_int(0, 1, 0) = 1"};

            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";
                for (String joinType : joinTypes) {
                    final String expectedOp = switch (joinType) {
                        case "LEFT" -> "Hash Left Outer Join" + modeSuffix;
                        case "RIGHT" -> "Hash Right Outer Join" + modeSuffix;
                        default -> "Hash Full Outer Join" + modeSuffix;
                    };
                    for (String[] spec : typeSpecs) {
                        final String type = spec[0];
                        final String sentinel = spec[1];
                        execute("DROP TABLE IF EXISTS a");
                        execute("DROP TABLE IF EXISTS b");
                        execute("CREATE TABLE a (id INT, k " + type + ")");
                        execute("CREATE TABLE b (id INT, k " + type + ")");
                        if (joinType.equals("RIGHT")) {
                            execute("INSERT INTO a VALUES (1, " + sentinel + ")");
                            execute("INSERT INTO b SELECT x::INT, " + sentinel + " FROM long_sequence(100)");
                        } else {
                            execute("INSERT INTO a SELECT x::INT, " + sentinel + " FROM long_sequence(100)");
                            execute("INSERT INTO b VALUES (1, " + sentinel + ")");
                        }

                        for (String on : onPredicates) {
                            final String sql = "SELECT count() FROM a " + joinType + " JOIN b ON " + on + " WHERE a.k = b.k";
                            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                                final long count = querySingleLongWithPlanCheck(sql, isFullFat, ctx, expectedOp);
                                if (joinType.equals("FULL")) {
                                    Assert.assertTrue("FULL join dropped rows for " + type + " / " + on + ": " + count, count >= 100L);
                                } else {
                                    Assert.assertEquals("dropped rows for " + joinType + " / " + type + " / " + on, 100L, count);
                                }
                            }
                        }
                    }
                }
            }

            // Also verify promotion via a later INNER JOIN and trailing JoinKeyFilter chain.
            execute("DROP TABLE IF EXISTS a");
            execute("DROP TABLE IF EXISTS b");
            execute("DROP TABLE IF EXISTS c");
            execute("CREATE TABLE a (id INT, k INT)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("CREATE TABLE c (id INT, k INT)");
            execute("INSERT INTO a SELECT x::INT, null FROM long_sequence(100)");
            execute("INSERT INTO b VALUES (1, null)");
            execute("INSERT INTO c VALUES (1, null)");

            final String[] joinQueries = {
                    "SELECT count() FROM a LEFT JOIN b ON rnd_boolean() JOIN c ON a.k = c.k AND b.k = c.k",
                    "SELECT count() FROM a LEFT JOIN b ON rnd_boolean() JOIN c ON a.k = c.k WHERE a.k = b.k",
                    "SELECT count() FROM a RIGHT JOIN b ON rnd_boolean() JOIN c ON a.k = c.k AND b.k = c.k",
                    "SELECT count() FROM a FULL JOIN b ON rnd_boolean() JOIN c ON a.k = c.k AND b.k = c.k",
            };
            final long[] minExpected = {100L, 100L, 1L, 100L};

            for (boolean isFullFat : new boolean[]{false, true}) {
                for (int q = 0; q < joinQueries.length; q++) {
                    try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                        ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                        final long count = querySingleLongWithPlanCheck(joinQueries[q], isFullFat, ctx, "impliedKey: true");
                        Assert.assertTrue("dropped rows for " + joinQueries[q] + ": " + count, count >= minExpected[q]);
                    }
                }
            }
        });
    }

    @Test
    public void testVolatileOnFilterSystimestampAndSysdateClockCrossing() throws Exception {
        // Reproduces live-clock crossing between Phase 2 and shouldEmitUnmatchedSlave() /
        // shouldEmitNullExtendedMaster() for systimestamp() and sysdate() across LEFT, RIGHT,
        // and FULL implied-key joins in both light and full-fat execution modes.
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            final long oneMinMicros = 60_000_000L;

            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";

                // 1. RIGHT and FULL with systimestamp(): staggered timestamps cross cutoff during Phase 2 -> Phase 3.
                for (String joinType : new String[]{"RIGHT", "FULL"}) {
                    execute("DROP TABLE IF EXISTS a");
                    execute("DROP TABLE IF EXISTS b");
                    execute("CREATE TABLE a (id INT, k INT)");
                    execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP)");
                    execute("INSERT INTO a VALUES (1, null)");
                    execute("INSERT INTO b SELECT (x - 1)::INT, null, ("
                            + (baseMicros - oneMinMicros + 55_000L) + " + (x - 1) * 1000)::TIMESTAMP FROM long_sequence(100)");

                    final AtomicLong ticks = new AtomicLong(baseMicros);
                    final boolean[] armed = {false};
                    final MicrosecondClock saved = testMicrosClock;
                    testMicrosClock = () -> armed[0] ? ticks.addAndGet(1_000L) : baseMicros;
                    try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                        ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                        final String sql = "SELECT count() FROM a " + joinType
                                + " JOIN b ON b.ts < dateadd('m', -1, systimestamp()) WHERE a.k = b.k";
                        final String expectedOp = joinType.equals("RIGHT")
                                ? "Hash Right Outer Join" + modeSuffix
                                : "Hash Full Outer Join" + modeSuffix;
                        final long count = querySingleLongWithArmedClock(sql, isFullFat, ctx, expectedOp, ticks, baseMicros, armed);
                        if (joinType.equals("RIGHT")) {
                            Assert.assertEquals("systimestamp() RIGHT dropped rows (fullFat=" + isFullFat + ")", 100L, count);
                        } else {
                            Assert.assertTrue("systimestamp() FULL dropped rows (fullFat=" + isFullFat + "): " + count, count >= 100L);
                        }
                    } finally {
                        testMicrosClock = saved;
                    }
                }

                // 2. LEFT with systimestamp(): each row's timestamp sits between call 2i+1 and 2i+2.
                execute("DROP TABLE IF EXISTS a");
                execute("DROP TABLE IF EXISTS b");
                execute("CREATE TABLE a (id INT, k INT, ts TIMESTAMP)");
                execute("CREATE TABLE b (id INT, k INT)");
                execute("INSERT INTO a SELECT (x - 1)::INT, null, ("
                        + (baseMicros - oneMinMicros + 1_500L) + " + (x - 1) * 2000)::TIMESTAMP FROM long_sequence(100)");
                execute("INSERT INTO b VALUES (1, null)");

                final AtomicLong leftTicks = new AtomicLong(baseMicros);
                final boolean[] leftArmed = {false};
                final MicrosecondClock savedLeft = testMicrosClock;
                testMicrosClock = () -> leftArmed[0] ? leftTicks.addAndGet(1_000L) : baseMicros;
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                    final String sql = "SELECT count() FROM a LEFT JOIN b ON a.ts < dateadd('m', -1, systimestamp()) WHERE a.k = b.k";
                    final long count = querySingleLongWithArmedClock(sql, isFullFat, ctx, "Hash Left Outer Join" + modeSuffix, leftTicks, baseMicros, leftArmed);
                    Assert.assertEquals("systimestamp() LEFT dropped rows (fullFat=" + isFullFat + ")", 100L, count);
                } finally {
                    testMicrosClock = savedLeft;
                }

                // 3. RIGHT with sysdate(): advancing millisecond clock crosses cutoff between Phase 2 and Phase 3.
                execute("DROP TABLE IF EXISTS a");
                execute("DROP TABLE IF EXISTS b");
                execute("CREATE TABLE a (id INT, k INT)");
                execute("CREATE TABLE b (id INT, k INT, d DATE)");
                execute("INSERT INTO a VALUES (1, null)");
                execute("INSERT INTO b SELECT (x - 1)::INT, null, ("
                        + (baseMicros / 1_000L + 55L) + " + (x - 1))::DATE FROM long_sequence(100)");

                final AtomicLong dateTicks = new AtomicLong(baseMicros);
                final boolean[] dateArmed = {false};
                final MicrosecondClock savedDate = testMicrosClock;
                testMicrosClock = () -> dateArmed[0] ? dateTicks.addAndGet(1_000L) : baseMicros;
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                    final String sql = "SELECT count() FROM a RIGHT JOIN b ON b.d < sysdate() WHERE a.k = b.k";
                    final long count = querySingleLongWithArmedClock(sql, isFullFat, ctx, "Hash Right Outer Join" + modeSuffix, dateTicks, baseMicros, dateArmed);
                    Assert.assertEquals("sysdate() RIGHT dropped rows (fullFat=" + isFullFat + ")", 100L, count);
                } finally {
                    testMicrosClock = savedDate;
                }
            }
        });
    }

    private static void assertPlanContains(RecordCursorFactory factory, String expectedSubstring) {
        planSink.of(factory, sqlExecutionContext);
        TestUtils.assertContains(planSink.getSink(), expectedSubstring);
    }

    private void assertQueryWithEvalCount(
            String sql,
            boolean isFullFat,
            SqlExecutionContext ctx,
            String expectedOperator,
            AtomicLong onClockCalls,
            long expectedCalls,
            String expectedRows
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = select(compiler, sql, ctx)) {
                planSink.of(factory, ctx);
                TestUtils.assertContains(planSink.getSink(), expectedOperator);
                TestUtils.assertContains(planSink.getSink(), "impliedKey: true");
                final StringSink sink = new StringSink();
                onClockCalls.set(0L);
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                }
                Assert.assertEquals("expected exact ON evaluation count (zero NULLxNULL re-evaluation)",
                        expectedCalls, onClockCalls.get());
                TestUtils.assertEquals(expectedRows, sink.toString());
            }
        }
    }

    private long querySingleLongWithArmedClock(
            String sql,
            boolean isFullFat,
            SqlExecutionContext ctx,
            String expectedSubstring,
            AtomicLong ticks,
            long baseMicros,
            boolean[] armed
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = select(compiler, sql, ctx)) {
                planSink.of(factory, ctx);
                TestUtils.assertContains(planSink.getSink(), expectedSubstring);
                TestUtils.assertContains(planSink.getSink(), "impliedKey: true");
                Assert.assertFalse("unexpected Nested Loop in plan: " + planSink.getSink(),
                        planSink.getSink().toString().contains("Nested Loop"));
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    ticks.set(baseMicros);
                    armed[0] = true;
                    try {
                        Assert.assertTrue(cursor.hasNext());
                        final long val = cursor.getRecord().getLong(0);
                        Assert.assertFalse(cursor.hasNext());
                        return val;
                    } finally {
                        armed[0] = false;
                    }
                }
            }
        }
    }

    private long querySingleLongWithPlanCheck(
            String sql,
            boolean isFullFat,
            SqlExecutionContext ctx,
            String expectedSubstring
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = select(compiler, sql, ctx)) {
                planSink.of(factory, ctx);
                TestUtils.assertContains(planSink.getSink(), expectedSubstring);
                TestUtils.assertContains(planSink.getSink(), "impliedKey: true");
                Assert.assertFalse("unexpected Nested Loop in plan: " + planSink.getSink(),
                        planSink.getSink().toString().contains("Nested Loop"));
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                    final long val = cursor.getRecord().getLong(0);
                    Assert.assertFalse(cursor.hasNext());
                    return val;
                }
            }
        }
    }

    private static String bruteForceOracle(
            List<RowA> rowsA,
            List<RowB> rowsB,
            List<String> rowsC,
            String joinType,
            String keyType,
            int onKind,
            int whereKind
    ) {
        final String nullKey = nullSentinel(keyType);
        final boolean preserveMaster = joinType.equals("LEFT") || joinType.equals("FULL");
        final boolean preserveSlave = joinType.equals("RIGHT") || joinType.equals("FULL");

        // Step 1: exact outer join A <joinType> JOIN B ON <onClause>
        final List<OuterRow> outerRows = new ArrayList<>();
        final boolean[] bMatched = new boolean[rowsB.size()];
        for (RowA a : rowsA) {
            boolean aMatched = false;
            for (int j = 0; j < rowsB.size(); j++) {
                final RowB b = rowsB.get(j);
                final boolean onPass = switch (onKind) {
                    case 0 -> b.x > 3;
                    case 1 -> a.x > 3;
                    case 2 -> a.x > b.u;
                    case 3 -> true;
                    default -> false;
                };
                if (onPass) {
                    aMatched = true;
                    bMatched[j] = true;
                    outerRows.add(new OuterRow(a.id, a.x, a.w, b.id, b.x, b.k, b.u));
                }
            }
            if (preserveMaster && !aMatched) {
                outerRows.add(new OuterRow(a.id, a.x, a.w, Numbers.INT_NULL, Numbers.INT_NULL, nullKey, Numbers.INT_NULL));
            }
        }
        if (preserveSlave) {
            for (int j = 0; j < rowsB.size(); j++) {
                if (!bMatched[j]) {
                    final RowB b = rowsB.get(j);
                    outerRows.add(new OuterRow(Numbers.INT_NULL, Numbers.INT_NULL, nullKey, b.id, b.x, b.k, b.u));
                }
            }
        }

        // Step 2: INNER JOIN C ON fa.w = fc.k AND fb.k = fc.k + WHERE
        final ObjList<int[]> out = new ObjList<>();
        for (OuterRow r : outerRows) {
            for (int cid = 0; cid < rowsC.size(); cid++) {
                final String ck = rowsC.get(cid);
                if (Objects.equals(r.aw, ck) && Objects.equals(r.bk, ck)) {
                    final boolean wherePass = switch (whereKind) {
                        case 1 -> r.ax != Numbers.INT_NULL && r.ax > 2;
                        case 2 -> r.bu != Numbers.INT_NULL && r.bu > 2;
                        case 3 -> Objects.equals(r.aw, nullKey);
                        default -> true;
                    };
                    if (wherePass) {
                        out.add(new int[]{r.aid, r.bid, cid});
                    }
                }
            }
        }

        out.sort(Comparator
                .comparingInt((int[] r) -> r[0])
                .thenComparingInt(r -> r[1])
                .thenComparingInt(r -> r[2]));

        final StringBuilder sb = new StringBuilder("aid\tbid\tcid\n");
        for (int i = 0, n = out.size(); i < n; i++) {
            final int[] row = out.getQuick(i);
            appendInt(sb, row[0]);
            sb.append('\t');
            appendInt(sb, row[1]);
            sb.append('\t');
            appendInt(sb, row[2]);
            sb.append('\n');
        }
        return sb.toString();
    }

    private static void appendInt(StringBuilder sb, int v) {
        if (v == Numbers.INT_NULL) {
            sb.append("null");
        } else {
            sb.append(v);
        }
    }

    private static String formatPerKeyOracle(TreeMap<Integer, long[]> perKeyStats) {
        final StringBuilder sb = new StringBuilder("k\tcnt\tmatched\tbsum\n");
        for (Map.Entry<Integer, long[]> entry : perKeyStats.entrySet()) {
            appendInt(sb, entry.getKey());
            final long[] bucket = entry.getValue();
            sb.append('\t').append(bucket[0])
                    .append('\t').append(bucket[1])
                    .append('\t');
            if (bucket[1] == 0L) {
                sb.append("null");
            } else {
                sb.append(bucket[2]);
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static long[] masterOnlyOuterJoinOracle(
            int[] aKey,
            int[] aCKey,
            int[] aVal,
            int[] bId,
            int[] bKey,
            int[] bVal,
            IntPredicate isInC,
            int keyNullSentinel,
            int cKeyNullSentinel,
            String joinType,
            int onKind,
            TreeMap<Integer, long[]> perKeyStats
    ) {
        final boolean isPreservingMaster = joinType.equals("LEFT") || joinType.equals("FULL");
        final boolean isPreservingSlave = joinType.equals("RIGHT") || joinType.equals("FULL");
        final int na = aKey.length;
        final int nb = bKey.length;
        final boolean[] isSlaveMatched = isPreservingSlave ? new boolean[nb] : null;
        long totalCount = 0L;
        long masterMatchedCount = 0L;
        long slaveMatchedCount = 0L;
        long slaveIdSum = 0L;
        for (int i = 0; i < na; i++) {
            final int ak = aKey[i];
            final int ac = aCKey[i];
            final int av = aVal[i];
            final boolean isMasterInC = isInC.test(ac);
            boolean hasMasterMatch = false;
            for (int j = 0; j < nb; j++) {
                final boolean isOnPass = switch (onKind) {
                    case 0 -> av < bVal[j];
                    case 1 -> av > 50;
                    case 2 -> bVal[j] > 50;
                    default -> throw new AssertionError("unexpected onKind=" + onKind);
                };
                if (isOnPass) {
                    hasMasterMatch = true;
                    if (isSlaveMatched != null) {
                        isSlaveMatched[j] = true;
                    }
                    if (isMasterInC && ak == bKey[j]) {
                        final int bid = bId != null ? bId[j] : 0;
                        totalCount++;
                        masterMatchedCount++;
                        slaveMatchedCount++;
                        slaveIdSum += bid;
                        if (perKeyStats != null) {
                            final long[] bucket = perKeyStats.computeIfAbsent(ak, k -> new long[3]);
                            bucket[0]++;
                            bucket[1]++;
                            bucket[2] += bid;
                        }
                    }
                }
            }
            if (isPreservingMaster && !hasMasterMatch && isMasterInC && ak == keyNullSentinel) {
                totalCount++;
                masterMatchedCount++;
                if (perKeyStats != null) {
                    final long[] bucket = perKeyStats.computeIfAbsent(ak, k -> new long[3]);
                    bucket[0]++;
                }
            }
        }
        if (isSlaveMatched != null && isInC.test(cKeyNullSentinel)) {
            for (int j = 0; j < nb; j++) {
                if (!isSlaveMatched[j] && bKey[j] == keyNullSentinel) {
                    final int bid = bId != null ? bId[j] : 0;
                    totalCount++;
                    slaveMatchedCount++;
                    slaveIdSum += bid;
                    if (perKeyStats != null) {
                        final long[] bucket = perKeyStats.computeIfAbsent(keyNullSentinel, k -> new long[3]);
                        bucket[0]++;
                        bucket[1]++;
                        bucket[2] += bid;
                    }
                }
            }
        }
        return new long[]{totalCount, masterMatchedCount, slaveMatchedCount, slaveIdSum};
    }

    private static ObjList<MutationStep> mutationSteps(MutationStep... steps) {
        final ObjList<MutationStep> list = new ObjList<>(steps.length);
        for (MutationStep step : steps) {
            list.add(step);
        }
        return list;
    }

    private static String nullSentinel(String keyType) {
        return keyType.equals("SHORT") ? "0" : null;
    }

    private static String randomKey(Rnd rnd, String keyType) {
        final int bucket = rnd.nextInt(4);
        if (bucket == 0) {
            return nullSentinel(keyType);
        }
        return switch (keyType) {
            case "INT", "SHORT" -> Integer.toString(bucket);
            default -> "k" + bucket;
        };
    }

    private static String toSqlLiteral(String val, String keyType) {
        if (val == null) {
            return "null";
        }
        return switch (keyType) {
            case "INT" -> val;
            case "SHORT" -> val + "::SHORT";
            default -> "'" + val + "'";
        };
    }

    private RecordCursorFactory compile(String sql, boolean isFullFat) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            return select(compiler, sql, sqlExecutionContext);
        }
    }

    private long[] countRowsAndBreakerChecks(String sql, boolean isFullFat) throws SqlException {
        final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
        final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(prev);
        ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
        try (RecordCursorFactory factory = compile(sql, isFullFat)) {
            long rows = 0;
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    rows++;
                }
            }
            return new long[]{rows, counting.getCheckCount()};
        } finally {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
        }
    }

    private void executeWithoutQueryMemoryLimit(String sql) throws SqlException {
        final long savedLimit = configuration.getQueryMemoryLimitBytes();
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
        try {
            execute(sql);
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
        }
    }

    private String fetchFullFatOracle(String sql) throws SqlException {
        try (RecordCursorFactory factory = compile(sql, true)) {
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            return sink.toString();
        }
    }

    private record OuterRow(int aid, int ax, String aw, int bid, int bx, String bk, int bu) {
    }

    private record RowA(int id, int x, String w) {
    }

    private record RowB(int id, int x, String k, int u) {
    }


    @Test
    public void testPhase3LazyScatteredHintOnParquetMaster() throws Exception {
        // Verifies shouldEmitUnmatchedSlave() lazily upgrades a multi-partition Parquet master from
        // MONOTONIC (4-buffer cap) to SCATTERED before rewinding via masterCursor.toTop(), while
        // keeping MONOTONIC when Phase 3 never rewinds.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_pq_m (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO a_pq_m SELECT "
                    + "(1 + (x % 20))::INT, "
                    + "(x % 50)::INT, "
                    + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 50) * 3_600_000_000L + ((x - 1) % 50) * 1000L) "
                    + "FROM long_sequence(1050)");
            execute("ALTER TABLE a_pq_m CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            execute("CREATE TABLE b_unmatched (k INT, v INT)");
            execute("INSERT INTO b_unmatched SELECT NULL::INT, 999 FROM long_sequence(40)");

            execute("CREATE TABLE b_no_null (k INT, v INT)");
            execute("INSERT INTO b_no_null VALUES (1, 10), (2, 10)");

            final String[] rewindSqls = {
                    "SELECT count(a.v), count(b.v) FROM a_pq_m a RIGHT JOIN b_unmatched b ON a.v > b.v WHERE a.k = b.k",
                    "SELECT count(a.v), count(b.v) FROM a_pq_m a FULL JOIN b_unmatched b ON a.v > b.v WHERE a.k = b.k",
            };
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String sql : rewindSqls) {
                    try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                        assertPlanContains(factory, "impliedKey: true");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
// [pr7674-only]                             cursor.collectFrameMemoryPools(pools);
                            Assert.assertTrue(pools.size() >= 1);
                            final PageFrameMemoryPool masterPool = pools.getQuick(0);
                            Assert.assertEquals("master should start MONOTONIC before Phase 3 rewind",
                                    ParquetDecodeHint.MONOTONIC, masterPool.getDecodeHint());
                            final long genBefore = masterPool.getBindGeneration();
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                            final long evictions = masterPool.getBindGeneration() - genBefore;
                            Assert.assertEquals("master should lazily upgrade to SCATTERED on Phase 3 rewind",
                                    ParquetDecodeHint.SCATTERED, masterPool.getDecodeHint());
                            Assert.assertTrue("expected all 20 Parquet frames cached on default budget, got " + masterPool.getCachedFrameCount(),
                                    masterPool.getCachedFrameCount() >= 20);
                            Assert.assertTrue("expected <= 32 evictions (initial MONOTONIC pass only), got " + evictions,
                                    evictions <= 32L);
                        }
                    }
                }

                // When Phase 3 never rewinds master (no NULL-key slave rows), master stays MONOTONIC.
                final String noRewindSql = "SELECT a.v, b.v FROM a_pq_m a RIGHT JOIN b_no_null b ON a.v > b.v WHERE a.k = b.k";
                try (RecordCursorFactory factory = compile(noRewindSql, isFullFat)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
// [pr7674-only]                         cursor.collectFrameMemoryPools(pools);
                        final PageFrameMemoryPool masterPool = pools.getQuick(0);
                        while (cursor.hasNext()) {
                            cursor.getRecord().getInt(0);
                        }
                        Assert.assertEquals("master should remain MONOTONIC when Phase 3 never rewinds",
                                ParquetDecodeHint.MONOTONIC, masterPool.getDecodeHint());
                    }
                }
            }

            // A cursor without a PageFrameMemoryPool inherits the default no-op hook.
            try (RecordCursorFactory factory = compile("SELECT x FROM long_sequence(1)", false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
// [pr7674-only]                     cursor.collectFrameMemoryPools(pools);
                    Assert.assertEquals(0, pools.size());
                }
            }
        });
    }


    @Test
    public void testPingPongScanWhenSlaveHasNoNullKeys() throws Exception {
        // When a >256-frame Parquet slave has no NULL-sentinel rows (skippedChainHead == CHAIN_END),
        // alternating forward/reverse scans over LongChain reuse the 256 LRU-hot frames instead of
        // cycling through all 300 frames on every unmatched NULL master row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE b_300_nonull (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO b_300_nonull SELECT "
                    + "(1 + (x % 30))::INT, "
                    + "(x % 50)::INT, "
                    + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 30) * 3_600_000_000L + ((x - 1) % 30) * 1000L) "
                    + "FROM long_sequence(9030)");
            execute("ALTER TABLE b_300_nonull CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // Mix of consecutive and interleaved unmatched NULL master rows plus matching non-NULL rows.
            execute("CREATE TABLE a_pp (id INT, k INT, v INT)");
            execute("INSERT INTO a_pp SELECT "
                    + "x::INT, "
                    + "CASE WHEN x <= 25 OR x % 2 = 0 THEN NULL ELSE (1 + (x % 30))::INT END, "
                    + "CASE WHEN x <= 25 OR x % 2 = 0 THEN -1 ELSE 100 END "
                    + "FROM long_sequence(60)");

            final String sql = "SELECT a.id, a.v, b.v FROM a_pp a LEFT JOIN b_300_nonull b ON a.v > b.v WHERE a.k = b.k ORDER BY 1, 3";
            final String expected = fetchFullFatOracle(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .returns(expected);

            // Without ping-pong, 43 unmatched NULL rows x 300 frames + 17 non-NULL rows x 300 frames
            // causes ~18,000 evictions; with ping-pong, each turnaround evicts only ~44 frames.
            final String countSql = "SELECT count(b.v), count() FROM a_pp a LEFT JOIN b_300_nonull b ON a.v > b.v WHERE a.k = b.k";
            try (RecordCursorFactory lightFactory = compile(countSql, false)) {
                try (RecordCursor cursor = lightFactory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
// [pr7674-only]                     cursor.collectFrameMemoryPools(pools);
                    Assert.assertEquals(2, pools.size());
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    final long genBefore = slavePool.getBindGeneration();
                    Assert.assertTrue(cursor.hasNext());
                    final long matched = cursor.getRecord().getLong(0);
                    final long total = cursor.getRecord().getLong(1);
                    Assert.assertFalse(cursor.hasNext());
                    final long evictions = slavePool.getBindGeneration() - genBefore;
                    Assert.assertTrue(matched > 0 && total > matched);
                    Assert.assertTrue("expected ping-pong to keep evictions < 6000 (vs ~18000 cyclic), got " + evictions,
                            evictions < 6_000L);
                }
            }
        });
    }


    @Test
    public void testSinglePassNullKeyScanCorrectnessVolatileAndEvictionReduction() throws Exception {
        // Exercises all three exit paths of scanNullKeySinglePass() (unmatched NULL-extension,
        // NULL-bucket match with remaining chain handoff, and non-NULL suppression with/without a
        // remaining NULL-bucket match), verifies zero double-evaluation of volatile ON predicates
        // after single-pass activates, and asserts ~1-pass Parquet eviction count on 90%-unmatched BOOL.
        assertMemoryLeak(() -> {
            // 1. All single-pass exit paths across LEFT and FULL joins (exact parity with full-fat + toTop).
            //    Slave b has insertion order (low -> high offset):
            //      row 1: (id=1, k=null, u=15)  <- lower-offset NULL row
            //      row 2: (id=2, k=1,    u=20)  <- non-NULL row
            //      row 3: (id=3, k=null, u=40)  <- higher-offset NULL row
            //      row 4: (id=4, k=2,    u=25)  <- non-NULL row
            //      row 5: (id=5, k=null, u=90)  <- highest-offset NULL row (never matched)
            //    Master a has 7 NULL-key rows exercising:
            //      a1(v=0), a2(v=0): 2 unmatched misses -> arms single-pass (consecutiveNullMisses == 2)
            //      a3(v=0):  SINGLE_PASS_EMIT_NULL_EXTENDED (0 matches)
            //      a4(v=22): matches non-NULL row 2 (22>20) BEFORE lower NULL row 1 (22>15) -> handoff emits (a4, b1) & marks b1 matched!
            //      a5(v=0), a6(v=0): re-arm single-pass after a4 reset consecutiveNullMisses
            //      a7(v=26): matches non-NULL row 4 (26>25) while higher NULL row 5 fails (26>90) and lower NULL row 1 matches (26>15)
            //      a8(v=0), a9(v=0): re-arm single-pass
            //      a10(v=50): matches higher NULL row 3 (50>40) directly -> emits (a10, b3) and resumes chain for (a10, b1)!
            //      a11(v=0), a12(v=0): re-arm single-pass
            //      a13(v=27) with a.v=b.u+2 -> only non-NULL row 4 (25+2=27) matches, NO NULL row matches -> SINGLE_PASS_SUPPRESSED!
            execute("CREATE TABLE sp_b (id INT, k INT, u INT)");
            execute("INSERT INTO sp_b VALUES (1, null, 15), (2, 1, 20), (3, null, 40), (4, 2, 25), (5, null, 90)");

            execute("CREATE TABLE sp_a (id INT, k INT, v INT)");
            execute("INSERT INTO sp_a VALUES "
                    + "(1, null, 0), (2, null, 0), (3, null, 0), "
                    + "(4, null, 22), "
                    + "(5, null, 0), (6, null, 0), (7, null, 26), "
                    + "(8, null, 0), (9, null, 0), (10, null, 50), "
                    + "(11, null, 0), (12, null, 0), (13, null, 27), "
                    + "(14, 1, 30)");

            final String[] paritySqls = {
                    "SELECT a.id aid, b.id bid FROM sp_a a LEFT JOIN sp_b b ON a.v > b.u WHERE a.k = b.k ORDER BY 1, 2",
                    "SELECT a.id aid, b.id bid FROM sp_a a FULL JOIN sp_b b ON a.v > b.u WHERE a.k = b.k ORDER BY 1, 2",
                    "SELECT a.id aid, b.id bid FROM sp_a a LEFT JOIN sp_b b ON a.v = b.u + 2 WHERE a.k = b.k ORDER BY 1, 2",
                    "SELECT a.id aid, b.id bid FROM sp_a a FULL JOIN sp_b b ON a.v = b.u + 2 WHERE a.k = b.k ORDER BY 1, 2",
            };
            for (String sql : paritySqls) {
                final String expected = fetchFullFatOracle(sql);
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanContaining("impliedKey: true")
                        .returns(expected);
            }

            // 2. Volatile ON predicate with 4 consecutive unmatched NULL master rows (rows 3 & 4 execute
            //    scanNullKeySinglePass): each (NULL a, NULL b) pair must still be evaluated at most once.
            final long baseMicros = 1_700_000_000_000_000L;
            final long oneMinMicros = 60_000_000L;
            final long crossTs = baseMicros - oneMinMicros + 21_000L;
            execute("CREATE TABLE sp_va (id INT, k INT)");
            execute("INSERT INTO sp_va VALUES (0, null), (1, null), (2, null), (3, null), (4, 1)");
            execute("CREATE TABLE sp_vb (id INT, k INT, ts TIMESTAMP)");
            execute("INSERT INTO sp_vb VALUES "
                    + "(0, null, " + crossTs + "::TIMESTAMP), "
                    + "(1, null, " + crossTs + "::TIMESTAMP), "
                    + "(2, 1, " + (crossTs + 1_000_000L) + "::TIMESTAMP)");

            final AtomicLong onClockCalls = new AtomicLong();
            // 4 NULL master rows x 2 NULL slave rows = 8 evaluations (reaching base + 20_000us < 21_000us);
            // any 9th evaluation (double-eval) crosses crossTs and would falsely suppress a NULL-extended row.
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public long getMicrosecondTimestamp() {
                    return baseMicros + onClockCalls.incrementAndGet() * 2_500L;
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                final String leftVolSql = "SELECT a.id aid, b.id bid FROM sp_va a LEFT JOIN sp_vb b "
                        + "ON a.id < 4 AND b.id < 2 AND b.ts < dateadd('m', -1, systimestamp()) "
                        + "WHERE a.k = b.k ORDER BY 1, 2";
                final String fullVolSql = "SELECT a.id aid, b.id bid FROM sp_va a FULL JOIN sp_vb b "
                        + "ON a.id < 4 AND b.id < 2 AND b.ts < dateadd('m', -1, systimestamp()) "
                        + "WHERE a.k = b.k ORDER BY 1, 2";

                assertQueryWithEvalCount(leftVolSql, false, ctx, "Hash Left Outer Join Light", onClockCalls, 8L, """
                        aid\tbid
                        0\tnull
                        1\tnull
                        2\tnull
                        3\tnull
                        """);
                assertQueryWithEvalCount(fullVolSql, false, ctx, "Hash Full Outer Join Light", onClockCalls, 8L, """
                        aid\tbid
                        null\t0
                        null\t1
                        0\tnull
                        1\tnull
                        2\tnull
                        3\tnull
                        """);
            }

            // 3. Multi-partition Parquet cache eviction check on 90%-unmatched BOOL (K=2):
            //    20 Parquet partitions with tight cache (~4 frames) and 60 master rows (54 unmatched false).
            //    Two-pass causes ~2,300 evictions (54*40 + 6*20); single-pass cuts it to ~1,260 (~1 pass/row).
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                execute("CREATE TABLE sp_b_pq (k BOOLEAN, v INT, p1 LONG, p2 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO sp_b_pq SELECT "
                        + "(x % 2 = 0), (x % 50)::INT, x, x * 2, "
                        + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 500) * 86_400_000_000L + ((x - 1) % 500) * 1000L) "
                        + "FROM long_sequence(10500)");
                execute("ALTER TABLE sp_b_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

                execute("CREATE TABLE sp_a_pq (k BOOLEAN, v INT)");
                execute("INSERT INTO sp_a_pq SELECT (x % 10 = 0), CASE WHEN x % 10 = 0 THEN 100 ELSE -1 END FROM long_sequence(60)");

                final String pqSql = "SELECT count(b.p1), count(b.p2), count() FROM sp_a_pq a LEFT JOIN sp_b_pq b ON a.v > b.v WHERE a.k = b.k";
                final String expected = fetchFullFatOracle(pqSql);
                assertQuery(pqSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                try (RecordCursorFactory lightFactory = compile(pqSql, false)) {
                    try (RecordCursor cursor = lightFactory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
// [pr7674-only]                         cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        cursor.getRecord().getLong(0);
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected single-pass evictions < 1600 (vs ~2300 two-pass), got " + evictions,
                                evictions < 1_600L);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }
        });
    }
}
