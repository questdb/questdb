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
import io.questdb.cairo.TableReader;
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
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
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
import java.util.concurrent.atomic.AtomicInteger;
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
    public void testFilterCursorClosedReleasesNativeStateLightAndFullFat() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sym_a AS (SELECT x::INT AS w, ('sym_' || x)::SYMBOL AS s FROM long_sequence(1_000))");
            execute("CREATE TABLE sym_b AS (SELECT x::INT AS k, (CASE WHEN x = 1 THEN 'other_1' ELSE 'sym_' || x END)::SYMBOL AS s FROM long_sequence(1_000))");

            final String bigPad = "x".repeat(64 * 1024);
            execute("CREATE TABLE json_a (w INT, s SYMBOL, j VARCHAR)");
            execute("CREATE TABLE json_b (k INT, s SYMBOL, j VARCHAR)");
            execute("INSERT INTO json_a VALUES (1, 'aaa', '{\"p\":\"aaa\",\"pad\":\"" + bigPad + "\"}'), (2, 'bbb', '{\"p\":\"zzz\"}')");
            execute("INSERT INTO json_b VALUES (1, 'bbb', '{\"p\":\"bbb\",\"pad\":\"" + bigPad + "\"}'), (2, 'bbb', '{\"p\":\"zzz\"}')");

            final String[][] joinSpecs = {{"LEFT", "Left"}, {"RIGHT", "Right"}, {"FULL", "Full"}};
            final StringSink sink = new StringSink();

            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";
                for (String[] joinSpec : joinSpecs) {
                    final String kw = joinSpec[0];
                    final String planJoin = joinSpec[1];

                    // 1. SYMBOL <> SYMBOL ON filter: EqSymFunctionFactory.Func grows a
                    // DirectIntIntHashMap (NATIVE_UNORDERED_MAP) that cursor.close() must shrink
                    // back to its initial capacity while the factory stays cached/open.
                    final String symSql = "SELECT a.w, b.k FROM sym_a a " + kw + " JOIN sym_b b ON a.s <> b.s WHERE a.w = b.k";
                    try (RecordCursorFactory factory = compile(symSql, isFullFat)) {
                        assertPlanContains(factory, "Hash " + planJoin + " Outer Join" + modeSuffix);
                        assertPlanContains(factory, "impliedKey: true");
                        assertPlanContains(factory, "filter: a.s!=b.s");

                        final long mapAfterCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP);
                        for (int run = 0; run < 2; run++) {
                            sink.clear();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            }
                            TestUtils.assertEquals("w\tk\n1\t1\n", sink);
                            Assert.assertEquals(
                                    "NATIVE_UNORDERED_MAP retained after cursor close (fullFat=" + isFullFat + ", join=" + kw + ", run=" + run + ")",
                                    mapAfterCompile,
                                    Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP)
                            );
                        }
                    }

                    // 2. json_extract() ON filter: JsonExtractFunction allocates a pointer
                    // DirectUtf8Sink (NATIVE_DIRECT_UTF8_SINK) in init() that cursor.close() must
                    // release on both normal completion and partial filter.init() failure.
                    final String jsonSql = "SELECT a.w, b.k FROM json_a a " + kw + " JOIN json_b b ON json_extract(a.j, '$.p') <> json_extract(b.j, '$.p') AND a.s IN ($1, 'none') WHERE a.w = b.k";
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "aaa");
                    try (RecordCursorFactory factory = compile(jsonSql, isFullFat)) {
                        assertPlanContains(factory, "Hash " + planJoin + " Outer Join" + modeSuffix);
                        assertPlanContains(factory, "impliedKey: true");

                        final long utf8SinkAfterCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                        for (int run = 0; run < 2; run++) {
                            sink.clear();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            }
                            TestUtils.assertEquals("w\tk\n1\t1\n", sink);
                            Assert.assertEquals(
                                    "NATIVE_DIRECT_UTF8_SINK retained after cursor close (fullFat=" + isFullFat + ", join=" + kw + ", run=" + run + ")",
                                    utf8SinkAfterCompile,
                                    Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK)
                            );
                        }

                        // Rebinding $1 as INT throws in InSymbolFunctionFactory.init() after both
                        // json_extract() calls already initialized; getCursor()'s catch closes the
                        // cursor and must release those pointer sinks without breaking reuse.
                        bindVariableService.clear();
                        bindVariableService.setInt(0, 42);
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("Expected SqlException for invalid bind type (fullFat=" + isFullFat + ", join=" + kw + ")");
                        } catch (SqlException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "inconvertible types");
                        }
                        Assert.assertEquals(
                                "NATIVE_DIRECT_UTF8_SINK retained after failed filter.init() (fullFat=" + isFullFat + ", join=" + kw + ")",
                                utf8SinkAfterCompile,
                                Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK)
                        );

                        bindVariableService.clear();
                        bindVariableService.setStr(0, "aaa");
                        sink.clear();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        }
                        TestUtils.assertEquals("w\tk\n1\t1\n", sink);
                        Assert.assertEquals(
                                "NATIVE_DIRECT_UTF8_SINK retained after recovery run (fullFat=" + isFullFat + ", join=" + kw + ")",
                                utf8SinkAfterCompile,
                                Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK)
                        );
                    } finally {
                        bindVariableService.clear();
                    }
                }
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
    public void testPhase3BoundedLookaheadUnderLimitAndRejectedTrailingRows() throws Exception {
        // Verifies collectPhase3Batch() bounds speculative lookahead over joinKeyFilters-rejected
        // and Phase-2-matched trailing slave rows under LIMIT 1 (and unannounced outer LIMIT 1),
        // and never decodes cold Parquet partitions speculatively after holding native or LIMIT-enough
        // Phase 3 candidates (first run and toTop(), Light and Full-Fat).
        assertMemoryLeak(() -> {
            // 1) 3-way native: 4 leading suppressed rows + 1 survivor + 40_000 joinKeyFilters-rejected
            //    trailing rows under LIMIT 1 (first run + toTop(), Light and Full-Fat).
            execute("CREATE TABLE p3la_a (k INT, v INT)");
            execute("INSERT INTO p3la_a SELECT (1 + (x % 20))::INT, 10::INT FROM long_sequence(100)");
            execute("CREATE TABLE p3la_b (id INT, k INT, u INT, tag INT)");
            execute("""
                    INSERT INTO p3la_b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 4 THEN 5 ELSE 100 END,
                           CASE WHEN x <= 5 THEN 1 ELSE 2 END
                    FROM long_sequence(40_005)
                    """);
            execute("CREATE TABLE p3la_c (k INT, tag INT)");
            execute("INSERT INTO p3la_c VALUES (NULL::INT, 1)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String sql = isFullFat
                        ? "SELECT a.v, b.id FROM p3la_a a RIGHT JOIN p3la_b b ON a.v > b.u "
                          + "JOIN p3la_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1"
                        : "SELECT a.v, b.id FROM p3la_a a RIGHT JOIN (SELECT * FROM p3la_b ORDER BY id DESC) b ON a.v > b.u "
                          + "JOIN p3la_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1";
                if (!isFullFat) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("impliedKey: true")
                            .returns("""
                                    v\tid
                                    null\t5
                                    """);
                }
                // Count circuit-breaker checks inside collectPhase3Batch() on toTop(): unbounded
                // lookahead across 40_000 rejected rows performs > 40_000 checks, while bounded
                // lookahead stops on the first rejected row (< 300 total checks).
                final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
                final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(prev);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                try (RecordCursorFactory factory = compile(sql, isFullFat);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertPlanContains(factory, "impliedKey: true");
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long checksAfterFirst = counting.getCheckCount();
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long toTopChecks = counting.getCheckCount() - checksAfterFirst;
                    Assert.assertTrue("expected bounded collectPhase3Batch lookahead on toTop() (< 1_000 checks vs > 40_000 unbounded), got "
                            + toTopChecks + " (fullFat=" + isFullFat + ")", toTopChecks < 1_000L);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }
            }

            // 2) Hybrid Parquet (production layout): 10 sealed Parquet partitions hold 10_000
            //    joinKeyFilters-rejected rows, followed by a non-NULL Parquet Day 10 (evicting
            //    Day 9 under 16KB cache so Day 9 is genuinely cold on Phase 3 entry), followed
            //    by the active native Day 11 (visited first by LIFO) holding 4 suppressed rows
            //    + 1 survivor. Clause 1 (!hasUnmeasuredFirstFrame && batchDistinctFrames == 0)
            //    must keep cold Day 9 (frame 9) uncached across first run and toTop().
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                execute("CREATE TABLE p3la_hpq (id INT, k INT, u INT, tag INT, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String widePad = "p".repeat(200);
                for (int d = 0; d < 10; d++) {
                    execute("INSERT INTO p3la_hpq "
                            + "SELECT (" + (d * 1_000) + " + x)::INT, NULL::INT, 100::INT, 2::INT, '" + widePad + "', "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(1_000)");
                }
                // Trailing non-NULL Parquet Day 10 (~12KB projected) evicts Day 9 under 16KB cache in Phase 1.
                execute("INSERT INTO p3la_hpq "
                        + "SELECT (20_000 + x)::INT, 99::INT, 100::INT, 2::INT, '" + widePad + "', "
                        + "('2025-01-11T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L) "
                        + "FROM long_sequence(1_000)");
                drainWalQueue();
                execute("ALTER TABLE p3la_hpq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                // Active native partition (Day 11): LIFO visits x=5..1 (4 suppressed then survivor id=10_001).
                execute("""
                        INSERT INTO p3la_hpq
                        SELECT (10_000 + x)::INT, NULL::INT,
                               CASE WHEN x = 1 THEN 100 ELSE 5 END,
                               1::INT, 'nat',
                               ('2025-01-12T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(5)
                        """);
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 16L * 1024L);
                final String hpqSql = "SELECT a.v, b.id FROM p3la_a a RIGHT JOIN p3la_hpq b ON a.v > b.u "
                        + "JOIN p3la_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1";
                assertQuery(hpqSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tid
                                null\t10001
                                """);
                try (RecordCursorFactory factory = compile(hpqSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals("cold Parquet frame 9 must remain uncached after hybrid first run",
                            -1L, slavePool.getFrameRetainedBytes(9));
                    final long genAfterFirst = slavePool.getBindGeneration();
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long toTopGenDelta = slavePool.getBindGeneration() - genAfterFirst;
                    Assert.assertEquals("cold Parquet frame 9 must remain uncached on hybrid toTop()",
                            -1L, slavePool.getFrameRetainedBytes(9));
                    Assert.assertEquals("expected zero cold Parquet decodes on hybrid toTop() LIMIT 1", 0L, toTopGenDelta);
                }

                // 3) Cold All-Parquet lookahead guards under 40KB cache (12KB-16KB per 1_000-row
                //    partition so 4 trailing non-NULL partitions evict Days 0..11 in Phase 1 while
                //    knownBytes <= remainingBudget never breaks on budget, and phase3LastMasterRows = 20
                //    so computePhase3SkipLimit(1) = 16 > 1 never breaks on the first rejected row):
                //    - 3a) 3-way LIMIT 1: Day 11 holds 4 suppressed + 1 survivor + 1 rejected row,
                //      so ONLY Clause 2 (skippedAfterCandidate > 0L) keeps cold Day 10 (frame 10) uncached.
                //    - 3b) 2-way direct LIMIT 2: Day 11 holds 4 suppressed + 2 survivors with
                //      phase3RemainingLimitedRows = 2 and rowCap = 3, so ONLY Clause 3
                //      (phase3RemainingLimitedRows >= 0L && batchSize >= phase3RemainingLimitedRows)
                //      keeps cold Day 10 (frame 10) uncached.
                execute("CREATE TABLE p3la_m20 (k INT, v INT)");
                execute("""
                        INSERT INTO p3la_m20
                        SELECT (1 + (x % 20))::INT, CASE WHEN x < 20 THEN 1 ELSE 10 END
                        FROM long_sequence(100)
                        """);
                execute("CREATE TABLE p3la_cpq (id INT, k INT, u INT, tag INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 11; d++) {
                    execute("INSERT INTO p3la_cpq "
                            + "SELECT (" + (d * 1_000) + " + x)::INT, CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, "
                            + "100::INT, 2::INT, "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(1_000)");
                }
                // Day 11 (frame 11): LIFO visits x=6..3 (4 suppressed @ m=20), x=2 (survivor id=10_002, tag=1),
                // then x=1 (id=10_001, tag=2 -> rejected in 3-way, 2nd survivor in 2-way LIMIT 2).
                execute("INSERT INTO p3la_cpq "
                        + "SELECT (10_000 + x)::INT, "
                        + "CASE WHEN x <= 6 THEN NULL::INT ELSE 99::INT END, "
                        + "CASE WHEN x <= 2 THEN 100 ELSE 5 END, "
                        + "CASE WHEN x BETWEEN 2 AND 6 THEN 1 ELSE 2 END, "
                        + "('2025-01-12T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L) "
                        + "FROM long_sequence(1_000)");
                // Days 12..15 (frames 12..15): 4 non-NULL Parquet partitions (48KB-64KB total) evict
                // Days 0..11 in Phase 1 under 40KB cache so Day 11 & Day 10 start cold with knownBytes <= 16KB.
                for (int d = 12; d < 16; d++) {
                    execute("INSERT INTO p3la_cpq "
                            + "SELECT (" + (d * 1_000) + " + x)::INT, 99::INT, 100::INT, 2::INT, "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(1_000)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3la_cpq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 40L * 1024L);
                // 3a) Clause 2 (skippedAfterCandidate > 0L) guard on cold Day 10 (frame 10).
                final String cpq3WaySql = "SELECT a.v, b.id FROM p3la_m20 a RIGHT JOIN p3la_cpq b ON a.v > b.u "
                        + "JOIN p3la_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1";
                try (RecordCursorFactory factory = compile(cpq3WaySql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_002, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals("Clause 2 must keep cold Parquet frame 10 uncached after first run",
                            -1L, slavePool.getFrameRetainedBytes(10));
                    final long genAfterFirst = slavePool.getBindGeneration();
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_002, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long toTopGenDelta = slavePool.getBindGeneration() - genAfterFirst;
                    Assert.assertEquals("Clause 2 must keep cold Parquet frame 10 uncached on toTop()",
                            -1L, slavePool.getFrameRetainedBytes(10));
                    Assert.assertTrue("expected zero cold Parquet decodes on 3-way toTop() LIMIT 1 (genDelta <= 1), got "
                            + toTopGenDelta, toTopGenDelta <= 1L);
                }
                // 3b) Clause 3 (phase3RemainingLimitedRows >= 0L && batchSize >= phase3RemainingLimitedRows).
                final String cpq2WayLim2Sql = "SELECT a.v, b.id FROM p3la_m20 a RIGHT JOIN p3la_cpq b ON a.v > b.u "
                        + "WHERE a.k = b.k LIMIT 2";
                try (RecordCursorFactory factory = compile(cpq2WayLim2Sql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_002, cursor.getRecord().getInt(1));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals("Clause 3 must keep cold Parquet frame 10 uncached after first run",
                            -1L, slavePool.getFrameRetainedBytes(10));
                    final long genAfterFirst = slavePool.getBindGeneration();
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_002, cursor.getRecord().getInt(1));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long toTopGenDelta = slavePool.getBindGeneration() - genAfterFirst;
                    Assert.assertEquals("Clause 3 must keep cold Parquet frame 10 uncached on toTop()",
                            -1L, slavePool.getFrameRetainedBytes(10));
                    Assert.assertTrue("expected zero cold Parquet decodes on 2-way toTop() LIMIT 2 (genDelta <= 1), got "
                            + toTopGenDelta, toTopGenDelta <= 1L);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

            // 4) 2-way with 20_000 trailing Phase-2-matched rows in matchIdsMap under unannounced
            //    outer WHERE ... LIMIT 1 and direct LIMIT 20_000, 20_001 vs LIMIT 20_000, 20_002:
            //    leading suppressed rows match at m=20 (phase3LastMasterRows = 20), so LIMIT fast-return
            //    skips 1 row on LIMIT 20_000, 20_001 vs 16 rows on LIMIT 20_000, 20_002 (exact delta 15).
            execute("CREATE TABLE p3la_m2 (k INT, v INT)");
            execute("INSERT INTO p3la_m2 VALUES (NULL::INT, 2)");
            execute("""
                    INSERT INTO p3la_m2
                    SELECT (1 + (x % 20))::INT, CASE WHEN x < 20 THEN 2 ELSE 10 END
                    FROM long_sequence(100)
                    """);
            execute("CREATE TABLE p3la_b2 (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3la_b2
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 4 THEN 5
                                WHEN x = 5 THEN 100
                                ELSE 1 END
                    FROM long_sequence(20_005)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String outerSql = isFullFat
                        ? "SELECT v, id FROM (SELECT a.v, b.id FROM p3la_m2 a RIGHT JOIN p3la_b2 b ON a.v > b.u WHERE a.k = b.k) WHERE coalesce(v, -1) = -1 LIMIT 1"
                        : "SELECT v, id FROM (SELECT a.v, b.id FROM p3la_m2 a RIGHT JOIN (SELECT * FROM p3la_b2 ORDER BY id DESC) b ON a.v > b.u WHERE a.k = b.k) WHERE coalesce(v, -1) = -1 LIMIT 1";
                if (!isFullFat) {
                    assertQuery(outerSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining("impliedKey: true")
                            .returns("""
                                    v\tid
                                    null\t5
                                    """);
                }
                final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
                final CountingSqlExecutionCircuitBreaker outerCounting = new CountingSqlExecutionCircuitBreaker(prev);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(outerCounting);
                try (RecordCursorFactory factory = compile(outerSql, isFullFat);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertPlanContains(factory, "impliedKey: true");
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long checksAfterFirst = outerCounting.getCheckCount();
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long outerToTopChecks = outerCounting.getCheckCount() - checksAfterFirst;
                    Assert.assertTrue("expected bounded Phase-2-matched lookahead on unannounced outer LIMIT 1 toTop() (< 25_000 checks), got "
                            + outerToTopChecks + " (fullFat=" + isFullFat + ")", outerToTopChecks < 25_000L);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }
                // Direct LIMIT 20_000, 20_001 pushes phase3RemainingLimitedRows = 1 into skipRows():
                // computePhase3SkipLimit(1) returns 1L via the LIMIT fast-return instead of
                // min(phase3LastMasterRows=20, 16) = 16L (exercised by LIMIT 20_000, 20_002).
                final String directLim1Sql = isFullFat
                        ? "SELECT a.v, b.id FROM p3la_m2 a RIGHT JOIN p3la_b2 b ON a.v > b.u WHERE a.k = b.k LIMIT 20_000, 20_001"
                        : "SELECT a.v, b.id FROM p3la_m2 a RIGHT JOIN (SELECT * FROM p3la_b2 ORDER BY id DESC) b ON a.v > b.u WHERE a.k = b.k LIMIT 20_000, 20_001";
                final String directLim2Sql = isFullFat
                        ? "SELECT a.v, b.id FROM p3la_m2 a RIGHT JOIN p3la_b2 b ON a.v > b.u WHERE a.k = b.k LIMIT 20_000, 20_002"
                        : "SELECT a.v, b.id FROM p3la_m2 a RIGHT JOIN (SELECT * FROM p3la_b2 ORDER BY id DESC) b ON a.v > b.u WHERE a.k = b.k LIMIT 20_000, 20_002";
                final long toTopChecksLim1;
                final CountingSqlExecutionCircuitBreaker counting1 = new CountingSqlExecutionCircuitBreaker(prev);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting1);
                try (RecordCursorFactory factory = compile(directLim1Sql, isFullFat);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertPlanContains(factory, "impliedKey: true");
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    final long checksAfterFirst = counting1.getCheckCount();
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    toTopChecksLim1 = counting1.getCheckCount() - checksAfterFirst;
                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }
                final long toTopChecksLim2;
                final CountingSqlExecutionCircuitBreaker counting2 = new CountingSqlExecutionCircuitBreaker(prev);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting2);
                try (RecordCursorFactory factory = compile(directLim2Sql, isFullFat);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    final long checksAfterFirst = counting2.getCheckCount();
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(5, cursor.getRecord().getInt(1));
                    toTopChecksLim2 = counting2.getCheckCount() - checksAfterFirst;
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }
                Assert.assertTrue("expected bounded Phase-2-matched lookahead on LIMIT 20_000, 20_001 toTop() (< 25_000 checks), got "
                        + toTopChecksLim1 + " (fullFat=" + isFullFat + ")", toTopChecksLim1 < 25_000L);
                Assert.assertEquals("LIMIT fast-return in computePhase3SkipLimit(1) must skip 1 vs 16 matched rows (delta 15, fullFat="
                        + isFullFat + ")", 15L, toTopChecksLim2 - toTopChecksLim1);
            }
        });
    }

    @Test
    public void testPhase3BoundedMasterScanFilteredAndParquetMaster() throws Exception {
        // Batched Phase 3 scans master once per slave candidate batch instead of rewinding master
        // for every unmatched NULL/sentinel slave row. Verifies exact results and bounded work
        // across filtered views, serial/async filters, SAMPLE BY ALIGN TO FIRST OBSERVATION,
        // ASOF JOIN, and >256-frame Parquet masters in both Light and Full-fat modes.
        assertMemoryLeak(() -> {
            // 1. Filtered native master (10_000 raw rows -> 50 surviving rows) with 200 unmatched
            //    NULL INT and BOOLEAN false slave rows.
            execute("CREATE TABLE p3_a (x LONG, k INT, kb BOOLEAN, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3_a
                    SELECT x, (1 + (x % 20))::INT, true, 10::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + x * 10_000L)
                    FROM long_sequence(10_000)
                    """);
            execute("CREATE VIEW p3_v AS (SELECT * FROM p3_a WHERE x > 9_950)");

            execute("CREATE TABLE p3_b (k INT, kb BOOLEAN, u INT)");
            execute("INSERT INTO p3_b SELECT NULL::INT, false, 100::INT FROM long_sequence(200)");

            execute("CREATE TABLE p3_b_supp (k INT, u INT)");
            execute("INSERT INTO p3_b_supp SELECT NULL::INT, 1::INT FROM long_sequence(200)");

            execute("CREATE TABLE p3_c_asof (k INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3_c_asof
                    SELECT (1 + (x % 20))::INT, x::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + x * 100_000L)
                    FROM long_sequence(1_000)
                    """);

            final String expected200 = """
                    count\tcount1\tcount2
                    0\t200\t200
                    """;
            final String expected0 = """
                    count\tcount1\tcount2
                    0\t0\t0
                    """;

            final String[] masterSqls = {
                    // Filtered VIEW (Async JIT Filter) with INT NULL and BOOLEAN false sentinels
                    "SELECT count(m.v), count(b.u), count() FROM p3_v m FULL JOIN p3_b b ON m.v > b.u WHERE m.k = b.k",
                    "SELECT count(m.v), count(b.u), count() FROM p3_v m RIGHT JOIN p3_b b ON m.v > b.u WHERE m.k = b.k",
                    "SELECT count(m.v), count(b.u), count() FROM p3_v m FULL JOIN p3_b b ON m.v > b.u WHERE m.kb = b.kb",
                    // SAMPLE BY ALIGN TO FIRST OBSERVATION (unmaterialized streaming master)
                    "SELECT count(m.v), count(b.u), count() FROM (SELECT ts, k, max(v) v FROM p3_a SAMPLE BY 10s ALIGN TO FIRST OBSERVATION) m FULL JOIN p3_b b ON m.v > b.u WHERE m.k = b.k",
                    // ASOF JOIN master (unmaterialized join master)
                    "SELECT count(m.v), count(b.u), count() FROM (SELECT a.ts, a.k, a.v FROM p3_v a ASOF JOIN p3_c_asof) m FULL JOIN p3_b b ON m.v > b.u WHERE m.k = b.k",
            };

            for (String sql : masterSqls) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .fullFatJoins(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .returns(expected200);
                }
            }

            // Early-exit suppression: all 200 slave rows satisfy ON against the very first master row.
            final String suppressedSql = "SELECT count(m.v), count(b.u), count() FROM p3_v m FULL JOIN p3_b_supp b ON m.v > b.u WHERE m.k = b.k";
            assertQuery(suppressedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("impliedKey: true")
                    .returns(expected0);

            // Serial Filter master: verify circuit-breaker work stays bounded (O(log S) Phase 3 master
            // rewinds instead of 200 rewinds, which would require >2_000_000 filter checks).
            final boolean isPrevParallelFilter = sqlExecutionContext.isParallelFilterEnabled();
            ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(false);
            try {
                final String serialSql = "SELECT count(m.v), count(b.u), count() FROM (SELECT * FROM p3_a WHERE x > 9_950) m FULL JOIN p3_b b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(serialSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("impliedKey: true", "Filter filter:")
                        .returns(expected200);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final long[] stats = countRowsAndBreakerChecks(serialSql, isFullFat);
                    Assert.assertEquals(1L, stats[0]);
                    Assert.assertTrue("expected bounded Phase 3 work (< 150_000 checks vs > 2_000_000 O(S_null*N)), got " + stats[1]
                            + " (fullFat=" + isFullFat + ")", stats[1] < 150_000L);
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(isPrevParallelFilter);
            }

            // 2. >256-frame Parquet master (300 hourly partitions, exceeds 256-frame SCATTERED cap)
            //    with 80 unmatched NULL slave rows: O(log S) Phase 3 rewinds keep evictions < 3_500
            //    instead of ~24_000.
            execute("CREATE TABLE p3_pq_m (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("""
                    INSERT INTO p3_pq_m
                    SELECT (1 + (x % 30))::INT, 10::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 3) * 3_600_000_000L + ((x - 1) % 3) * 1_000L)
                    FROM long_sequence(900)
                    """);
            execute("ALTER TABLE p3_pq_m CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            execute("CREATE TABLE p3_b80 (k INT, u INT)");
            execute("INSERT INTO p3_b80 SELECT NULL::INT, 100::INT FROM long_sequence(80)");

            final String pqMasterSql = "SELECT count(m.v), count(b.u), count() FROM p3_pq_m m FULL JOIN p3_b80 b ON m.v > b.u WHERE m.k = b.k";
            final String expected80 = """
                    count\tcount1\tcount2
                    0\t80\t80
                    """;
            assertQuery(pqMasterSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("impliedKey: true")
                    .returns(expected80);

            for (boolean isFullFat : new boolean[]{false, true}) {
                try (RecordCursorFactory factory = compile(pqMasterSql, isFullFat)) {
                    assertPlanContains(factory, "impliedKey: true");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertTrue(pools.size() >= 1);
                        final PageFrameMemoryPool masterPool = pools.getQuick(0);
                        final long genBefore = masterPool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(80L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = masterPool.getBindGeneration() - genBefore;
                        Assert.assertEquals(ParquetDecodeHint.SCATTERED, masterPool.getDecodeHint());
                        Assert.assertTrue("expected < 3_500 master evictions (vs ~24_000 unbatched), got " + evictions
                                + " (fullFat=" + isFullFat + ")", evictions < 3_500L);
                    }
                }
            }
        });
    }

    @Test
    public void testPhase3ColdParquetCapStaleFrameBytesAndTrackedShrink() throws Exception {
        // Covers:
        // 1) Stale frameBytes across measureAndTrackSlaveFrame() + 0-byte ALTER ADD COLUMN Parquet
        //    partitions, plus independent !isFromDeferred budget-break separation under deferral.
        // 2) Online 2x cold Parquet decode cap (batchColdFrames >= maxBatchColdFrames), warm-to-cold
        //    toTop() stability, and independent Clause 1 (native-only batch) protection.
        // 3) Post-measureAndTrackSlaveFrame eviction re-check and joinKeyFilters-rejected oversized
        //    cold-frame eviction guards.
        // 4) Mixed and multi-step ALTER COLUMN TYPE Parquet partitions reusing PageFrameMemoryRecord
        //    type-cast metadata across Phase 3 frame switches.
        // 5) Geometric power-of-two shrinkPhase3BatchIfPending() compaction & shrink under
        //    MemoryTracker pressure in both Light and Full-Fat modes.
        assertMemoryLeak(() -> {
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            final long savedQueryMemLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // 1a) WAL Parquet partition converted before ALTER TABLE ADD COLUMN (0 decoded bytes)
                //     + deferral: must emit exact 4 rows with no assertion failure or duplicate rows.
                execute("CREATE TABLE p3v11_m1 (k INT, v INT)");
                execute("INSERT INTO p3v11_m1 VALUES (NULL, -999), (201, 10), (202, 10), (1, 50)");
                execute("CREATE TABLE p3v11_b1 (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO p3v11_b1 VALUES ('2025-01-02T00:00:00Z', 1)");
                drainWalQueue();
                execute("ALTER TABLE p3v11_b1 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("ALTER TABLE p3v11_b1 ADD COLUMN k INT");
                execute("ALTER TABLE p3v11_b1 ADD COLUMN u INT");
                execute("""
                        INSERT INTO p3v11_b1
                        SELECT ('2025-01-01T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L), x::INT,
                               CASE WHEN x = 1 THEN NULL::INT WHEN x = 2 THEN 202 ELSE 99 END,
                               CASE WHEN x = 1 THEN 100 ELSE 999 END
                        FROM long_sequence(5_000)
                        """);
                execute("INSERT INTO p3v11_b1 VALUES ('2025-01-03T00:00:00Z', 1, NULL, 100)");
                execute("""
                        INSERT INTO p3v11_b1
                        SELECT ('2025-01-04T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L), x::INT,
                               CASE WHEN x = 1 THEN NULL::INT ELSE 99 END,
                               CASE WHEN x = 1 THEN 100 ELSE 999 END
                        FROM long_sequence(5_000)
                        """);
                execute("""
                        INSERT INTO p3v11_b1
                        SELECT ('2025-01-05T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L), x::INT,
                               CASE WHEN x = 1 THEN 201 ELSE 99 END, 999
                        FROM long_sequence(5_000)
                        """);
                execute("""
                        INSERT INTO p3v11_b1
                        SELECT ('2025-01-06T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L), x::INT, NULL::INT, 5
                        FROM long_sequence(7)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3v11_b1 CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-02'");
                execute("ALTER TABLE p3v11_b1 CONVERT PARTITION TO PARQUET WHERE ts >= '2025-01-04' AND ts < '2025-01-06'");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 80_000L);
                assertQuery("SELECT m.v, b.u FROM p3v11_m1 m RIGHT JOIN p3v11_b1 b ON m.v > b.u WHERE m.k = b.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tu
                                null\t100
                                null\t100
                                null\tnull
                                null\t100
                                """);

                // 1b) Window + ORDER BY over WAL Parquet with 0-byte pre-ADD-COLUMN frame under 24KB
                //     cache: exact 24 rows (22 non-NULL u) under deferral and bounded bindGeneration
                //     under 200-row master (no O(M) thrashing).
                execute("CREATE TABLE p3v11_m2 (k INT, v INT)");
                execute("INSERT INTO p3v11_m2 VALUES (1, 1), (1, 2), (1, 3), (1, 4), (1, 5), (1, 6)");
                execute("CREATE TABLE p3v11_m200 (k INT, v INT)");
                execute("INSERT INTO p3v11_m200 SELECT 1::INT, x::INT FROM long_sequence(200)");
                execute("CREATE TABLE p3v11_b2 (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO p3v11_b2 VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-01T00:00:01.000000Z')");
                drainWalQueue();
                execute("ALTER TABLE p3v11_b2 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("ALTER TABLE p3v11_b2 ADD COLUMN k INT");
                execute("ALTER TABLE p3v11_b2 ADD COLUMN u INT");
                execute("ALTER TABLE p3v11_b2 ADD COLUMN ord INT");
                execute("""
                        INSERT INTO p3v11_b2
                        SELECT ('2024-01-02T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L),
                               999::INT, 0::INT, CASE WHEN x = 1 THEN 650 ELSE 4 END::INT
                        FROM long_sequence(1_280)
                        """);
                execute("""
                        INSERT INTO p3v11_b2
                        SELECT ('2024-01-03T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L),
                               CASE WHEN x <= 6 THEN NULL::INT ELSE 999::INT END,
                               CASE WHEN x <= 6 THEN 1_000::INT ELSE 0::INT END,
                               CASE WHEN x = 1 THEN 500 WHEN x = 2 THEN 501 WHEN x = 3 THEN 502
                                    WHEN x = 4 THEN 503 WHEN x = 5 THEN 600 WHEN x = 6 THEN 601
                                    ELSE 1 END::INT
                        FROM long_sequence(1_024)
                        """);
                execute("""
                        INSERT INTO p3v11_b2
                        SELECT ('2024-01-04T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L),
                               CASE WHEN x <= 15 THEN NULL::INT ELSE 999::INT END,
                               CASE WHEN x <= 15 THEN 1_000::INT ELSE 0::INT END,
                               CASE WHEN x = 1 THEN 800 WHEN x = 2 THEN 300
                                    WHEN x <= 15 THEN (7 + x)::INT
                                    ELSE 2 END::INT
                        FROM long_sequence(1_024)
                        """);
                execute("""
                        INSERT INTO p3v11_b2
                        SELECT ('2024-01-05T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L),
                               CASE WHEN x <= 9 THEN NULL::INT ELSE 999::INT END,
                               CASE WHEN x = 9 THEN 1_000::INT ELSE 0::INT END,
                               CASE WHEN x <= 8 THEN (399 + x)::INT WHEN x = 9 THEN 100 ELSE 3 END::INT
                        FROM long_sequence(1_024)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3v11_b2 CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-02'");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 24_576L);
                final String winSortSlave = """
                        (SELECT k, u,
                                CASE WHEN rn = 1 THEN 700L WHEN rn = 2 THEN 200L ELSE ord::LONG + cnt * 0L END AS sk
                         FROM (SELECT k, u, ord, row_number() OVER () AS rn, count() OVER () AS cnt FROM p3v11_b2)
                         ORDER BY sk)
                        """;
                assertQuery("SELECT count(), count(s.u) FROM p3v11_m2 a RIGHT JOIN " + winSortSlave + " s ON a.v > s.u WHERE a.k = s.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1
                                24\t22
                                """);
                final String thrashSql = "SELECT a.v, s.u FROM p3v11_m200 a RIGHT JOIN " + winSortSlave + " s ON a.v > s.u WHERE a.k = s.k";
                try (RecordCursorFactory factory = compile(thrashSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    final long genBefore = slavePool.getBindGeneration();
                    int rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    final long genDelta = slavePool.getBindGeneration() - genBefore;
                    Assert.assertEquals(24, rows);
                    Assert.assertTrue("expected zero O(M) Parquet LRU thrashing (< 80 bindGen bumps vs > 400 thrashing), got " + genDelta,
                            genDelta < 80L);
                }

                // 1c) Independent !isFromDeferred budget-break separation test: 17 suppressed rows
                //     ramp Batch 7 rowCap to 9 (batches 1+1+2+3+4+6 = 17), so Batch 7 collects all 8 rows
                //     [F_A(500), F_C(450, 0B, eliminated @ m=1), F_B(400), F_A(350), F_C(300, 0B),
                //     F_A(250, 240, 230)] under a 24KB budget and defers 6 rows [F_B(400), F_A(350),
                //     F_C(300), F_A(250, 240, 230)] on m=3 (M=3). On Batch 8 (spareOverhead=7, denom=3,
                //     rowCap=3), F_B+F_A reaches batchRetainedBytes == phase3SlaveBudgetBytes before
                //     deferred F_C(300, 0B); !isFromDeferred must admit F_C(0B) without parking/duplicating it.
                execute("CREATE TABLE p3v11_def_m (k INT, v INT)");
                execute("INSERT INTO p3v11_def_m VALUES (1, 10), (1, 20), (1, 30)");
                execute("CREATE TABLE p3v11_def_b (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO p3v11_def_b VALUES ('2024-02-01T00:00:00Z'), ('2024-02-01T00:00:01Z')");
                drainWalQueue();
                execute("ALTER TABLE p3v11_def_b CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("ALTER TABLE p3v11_def_b ADD COLUMN k INT");
                execute("ALTER TABLE p3v11_def_b ADD COLUMN u INT");
                execute("ALTER TABLE p3v11_def_b ADD COLUMN ord INT");
                execute("""
                        INSERT INTO p3v11_def_b
                        SELECT ('2024-02-02T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               CASE WHEN x <= 22 THEN NULL::INT ELSE 999::INT END,
                               CASE WHEN x <= 17 THEN 0::INT WHEN x <= 22 THEN 1_000::INT ELSE 0::INT END,
                               CASE WHEN x <= 17 THEN (899 + x)::INT WHEN x = 18 THEN 500::INT
                                    WHEN x = 19 THEN 350::INT WHEN x = 20 THEN 250::INT
                                    WHEN x = 21 THEN 240::INT WHEN x = 22 THEN 230::INT ELSE 1::INT END
                        FROM long_sequence(1_024)
                        """);
                execute("""
                        INSERT INTO p3v11_def_b
                        SELECT ('2024-02-03T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               CASE WHEN x = 1 THEN NULL::INT ELSE 999::INT END,
                               CASE WHEN x = 1 THEN 1_000::INT ELSE 0::INT END,
                               CASE WHEN x = 1 THEN 400::INT ELSE 2::INT END
                        FROM long_sequence(1_024)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3v11_def_b CONVERT PARTITION TO PARQUET WHERE ts >= '2024-02-02'");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 24_576L);
                final String defSlave = """
                        (SELECT k, u,
                                CASE WHEN rn = 1 THEN 450L WHEN rn = 2 THEN 300L ELSE ord::LONG + cnt * 0L END AS sk
                         FROM (SELECT k, u, ord, row_number() OVER () AS rn, count() OVER () AS cnt FROM p3v11_def_b)
                         ORDER BY sk)
                        """;
                assertQuery("SELECT s.sk, s.u FROM p3v11_def_m a RIGHT JOIN " + defSlave + " s "
                        + "ON (s.sk = 450 AND a.v = 10) OR a.v > s.u WHERE a.k = s.k ORDER BY s.sk")
                        .noLeakCheck()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                sk\tu
                                230\t1000
                                240\t1000
                                250\t1000
                                300\tnull
                                350\t1000
                                400\t1000
                                500\t1000
                                """);

                // 2) Online 2x cold Parquet decode cap under unannounced outer / 3-way LIMIT 1:
                //    20 cold Parquet partitions (Days 0..19, ~12KB each) + Day 20 (709 suppressed +
                //    1 survivor -> Batch 16 rowCap = 355) + 25 trailing non-NULL partitions evicting
                //    Days 0..20 under 256KB cache (so all 20 cold frames fit in cache budget).
                //    batchColdFrames >= maxBatchColdFrames must decode at most 1 cold partition
                //    (Day 19), leaving Day 18 (frame 18) uncached.
                execute("CREATE TABLE p3v11_ca (k INT, v INT)");
                execute("INSERT INTO p3v11_ca SELECT x::INT, CASE WHEN x < 20 THEN 1 ELSE 10 END FROM long_sequence(20)");
                execute("CREATE TABLE p3v11_cc (k INT, tag INT)");
                execute("INSERT INTO p3v11_cc VALUES (NULL::INT, 1)");
                execute("CREATE TABLE p3v11_cb (id INT, k INT, u INT, tag INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 20; d++) {
                    execute("INSERT INTO p3v11_cb "
                            + "SELECT (" + (d * 1_000) + " + x)::INT, CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, "
                            + "100::INT, 1::INT, "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(1_000)");
                }
                execute("""
                        INSERT INTO p3v11_cb
                        SELECT (20_000 + x)::INT,
                               CASE WHEN x <= 710 THEN NULL::INT ELSE 99::INT END,
                               CASE WHEN x = 1 THEN 100 ELSE 5 END,
                               1::INT,
                               ('2025-01-21T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_000)
                        """);
                for (int d = 21; d < 46; d++) {
                    execute("INSERT INTO p3v11_cb "
                            + "SELECT (" + (d * 1_000) + " + x)::INT, 99::INT, 100::INT, 1::INT, "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(1_000)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3v11_cb CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256L * 1024L);
                final String[] unannouncedLimitSqls = {
                        "SELECT a.v, b.id FROM p3v11_ca a RIGHT JOIN p3v11_cb b ON a.v > b.u "
                                + "JOIN p3v11_cc c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1",
                        "SELECT v, id FROM (SELECT a.v, b.id FROM p3v11_ca a RIGHT JOIN p3v11_cb b ON a.v > b.u WHERE a.k = b.k) "
                                + "WHERE coalesce(v, -1) = -1 LIMIT 1",
                };
                for (String limSql : unannouncedLimitSqls) {
                    try (RecordCursorFactory factory = compile(limSql, false);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertPlanContains(factory, "impliedKey: true");
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(20_001, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals("cold Parquet frame 18 must remain uncached under unannounced LIMIT 1: " + limSql,
                                -1L, slavePool.getFrameRetainedBytes(18));
                        Assert.assertEquals("cold Parquet frame 0 must remain uncached under unannounced LIMIT 1: " + limSql,
                                -1L, slavePool.getFrameRetainedBytes(0));
                    }
                }

                // 2b) Warm-to-cold Parquet transition (phase3CompletedColdFrames == 0 -> maxBatchColdFrames == 0):
                //     18 equal-sized ~16KB Parquet partitions under a 17-partition cache budget (Day 1..17 warm,
                //     Day 0 cold). Pass 1 must not speculatively decode cold Day 0 on top of warm Day 1's
                //     survivor, keeping Day 0 uncached and avoiding any toTop() cascading LRU evictions.
                execute("CREATE TABLE p3v11_w2c (id INT, k INT, u INT, tag INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 18; d++) {
                    final String kExpr;
                    final String uExpr;
                    if (d == 17) {
                        kExpr = "CASE WHEN x <= 4 THEN NULL::INT ELSE 99::INT END";
                        uExpr = "CASE WHEN x <= 4 THEN 5::INT ELSE 100::INT END";
                    } else if (d >= 2) {
                        kExpr = "CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END";
                        uExpr = "CASE WHEN x = 1 THEN 5::INT ELSE 100::INT END";
                    } else {
                        kExpr = "CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END";
                        uExpr = "100::INT";
                    }
                    execute("INSERT INTO p3v11_w2c "
                            + "SELECT (" + (d * 10_000) + " + x)::INT, " + kExpr + ", " + uExpr + ", 1::INT, "
                            + "('2025-03-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(1_024)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3v11_w2c CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 272L * 1024L);
                final String w2cSql = "SELECT a.v, b.id FROM p3v11_ca a RIGHT JOIN p3v11_w2c b ON a.v > b.u "
                        + "JOIN p3v11_cc c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1";
                try (RecordCursorFactory factory = compile(w2cSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertPlanContains(factory, "impliedKey: true");
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals("warm-only batch must not speculatively decode cold Day 0",
                            -1L, slavePool.getFrameRetainedBytes(0));
                    for (int pass = 2; pass <= 3; pass++) {
                        final long genBefore = slavePool.getBindGeneration();
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                        final long genDelta = slavePool.getBindGeneration() - genBefore;
                        Assert.assertEquals("cold Day 0 must remain uncached on toTop() pass " + pass,
                                -1L, slavePool.getFrameRetainedBytes(0));
                        Assert.assertTrue("expected zero cold Parquet decodes on toTop() pass " + pass
                                + " (genDelta <= 1), got " + genDelta, genDelta <= 1L);
                    }
                }

                // 2c) Independent Clause 1 (!hasUnmeasuredFirstFrame && batchDistinctFrames == 0) guard
                //     when phase3CompletedColdFrames == 1: LIFO visits cold Parquet Day 2 (4 suppressed ->
                //     phase3CompletedColdFrames = 1, maxBatchColdFrames = 1), then Native Day 1 (1 survivor),
                //     then cold Parquet Day 0. Only Clause 1 keeps cold Day 0 uncached under unannounced LIMIT 1.
                execute("CREATE TABLE p3v11_cl1 (id INT, k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3v11_cl1
                        SELECT x::INT, CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, 100::INT,
                               ('2025-04-01T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_000)
                        """);
                execute("INSERT INTO p3v11_cl1 VALUES (10_001, NULL, 100, '2025-04-02T00:00:00Z')");
                execute("""
                        INSERT INTO p3v11_cl1
                        SELECT (20_000 + x)::INT, CASE WHEN x <= 4 THEN NULL::INT ELSE 99::INT END,
                               CASE WHEN x <= 4 THEN 5::INT ELSE 100::INT END,
                               ('2025-04-03T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_000)
                        """);
                execute("""
                        INSERT INTO p3v11_cl1
                        SELECT (30_000 + x)::INT, 99::INT, 100::INT,
                               ('2025-04-04T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_000)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3v11_cl1 CONVERT PARTITION TO PARQUET WHERE ts < '2025-04-02'");
                execute("ALTER TABLE p3v11_cl1 CONVERT PARTITION TO PARQUET WHERE ts >= '2025-04-03'");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 16L * 1024L);
                final String cl1Sql = "SELECT v, id FROM ("
                        + "SELECT a.v, b.id FROM p3v11_ca a RIGHT JOIN p3v11_cl1 b ON a.v > b.u WHERE a.k = b.k"
                        + ") WHERE coalesce(v, -1) = -1 LIMIT 1";
                try (RecordCursorFactory factory = compile(cl1Sql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertPlanContains(factory, "impliedKey: true");
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertTrue("cold Parquet frame 2 must have decoded in Phase 3 to arm maxBatchColdFrames=1",
                            slavePool.getFrameRetainedBytes(2) > 0L);
                    Assert.assertEquals("Clause 1 must keep cold Parquet frame 0 uncached behind native Day 1",
                            -1L, slavePool.getFrameRetainedBytes(0));
                }

                // 3a) Independent post-measureAndTrackSlaveFrame cold-break re-check (60_000B cache,
                //     16B/row for id, k, u, ord): F0=40KB, F1=0B (pre-ADD-COLUMN, knownBytes=0B),
                //     F2=56KB, F3=24KB, F4=8KB. During Phase 1, F4 (8KB) stays pinned while F2 -> F3 -> F1
                //     reuse the single unpinned 56KB shell, leaving [F1 (56KB shell), F4 (8KB)] warm and
                //     F0 (40KB < 60KB) cold at Phase 3 entry (where unbindAll() unpins F4). After warm F4
                //     (4 suppressed) and warm F1 (sk=960 suppressed), Batch 5 starts on cold F0
                //     (unmeasuredFirstFrame, batchColdFrames=1, maxBatchColdFrames=0), then sees warm F1
                //     (sk=350). measureAndTrackSlaveFrame(F0) reuses F4's shell, grows F0 to 40KB, and
                //     trims F1's 56KB shell from LRU (frameBytes -> -1L). Neither budget (40KB < 60KB) nor
                //     knownBytes (0B <= 20KB) breaks; ONLY the post-measure cold-break re-check parks F1
                //     and keeps frame 1 uncached under unannounced LIMIT 1.
                execute("CREATE TABLE p3v11_mono (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO p3v11_mono VALUES ('2025-05-02T00:00:00Z'), ('2025-05-02T00:00:01Z')");
                drainWalQueue();
                execute("ALTER TABLE p3v11_mono CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("ALTER TABLE p3v11_mono ADD COLUMN id INT");
                execute("ALTER TABLE p3v11_mono ADD COLUMN k INT");
                execute("ALTER TABLE p3v11_mono ADD COLUMN u INT");
                execute("ALTER TABLE p3v11_mono ADD COLUMN ord INT");
                execute("""
                        INSERT INTO p3v11_mono
                        SELECT ('2025-05-01T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               x::INT,
                               CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END,
                               100::INT,
                               CASE WHEN x = 1 THEN 400::INT WHEN x = 2 THEN 940::INT ELSE 1::INT END
                        FROM long_sequence(2_500)
                        """);
                execute("""
                        INSERT INTO p3v11_mono
                        SELECT ('2025-05-03T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               (20_000 + x)::INT, 99::INT, 100::INT,
                               CASE WHEN x = 1 THEN 945::INT ELSE 2::INT END
                        FROM long_sequence(3_500)
                        """);
                execute("""
                        INSERT INTO p3v11_mono
                        SELECT ('2025-05-04T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               (30_000 + x)::INT, 99::INT, 100::INT,
                               CASE WHEN x = 1 THEN 950::INT ELSE 3::INT END
                        FROM long_sequence(1_500)
                        """);
                execute("""
                        INSERT INTO p3v11_mono
                        SELECT ('2025-05-05T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               (40_000 + x)::INT,
                               CASE WHEN x <= 4 THEN NULL::INT ELSE 99::INT END,
                               CASE WHEN x <= 4 THEN 5::INT ELSE 100::INT END,
                               CASE WHEN x <= 4 THEN (980 + x)::INT WHEN x = 5 THEN 980::INT ELSE 4::INT END
                        FROM long_sequence(500)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3v11_mono CONVERT PARTITION TO PARQUET WHERE ts < '2025-05-02'");
                execute("ALTER TABLE p3v11_mono CONVERT PARTITION TO PARQUET WHERE ts >= '2025-05-03'");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 60_000L);
                final String monoSlave = """
                        (SELECT id, k, u,
                                CASE WHEN rn = 2_501 THEN 350L WHEN rn = 2_502 THEN 960L ELSE ord::LONG + cnt * 0L END AS sk
                         FROM (SELECT id, k, u, ord, row_number() OVER () AS rn, count() OVER () AS cnt FROM p3v11_mono)
                         ORDER BY sk)
                        """;
                final String monoSql = "SELECT v, id FROM ("
                        + "SELECT a.v, b.id FROM p3v11_ca a RIGHT JOIN " + monoSlave + " b "
                        + "ON (b.sk = 960 AND a.v = 1) OR a.v > b.u WHERE a.k = b.k"
                        + ") WHERE coalesce(v, -1) = -1 LIMIT 1";
                try (RecordCursorFactory factory = compile(monoSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertPlanContains(factory, "impliedKey: true");
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals("post-measure cold-break re-check must keep evicted frame 1 uncached",
                            -1L, slavePool.getFrameRetainedBytes(1));
                }

                // 3b) joinKeyFilters-rejected oversized cold Parquet frame eviction guard: under a
                //     40_000B cache, cold F3 and F2 (32_000B each < 40_000B, suppressed) bump
                //     phase3CompletedColdFrames to 2 (maxBatchColdFrames = 2), F1 (0B pre-ADD-COLUMN,
                //     tag=NULL matching c.tag=NULL) allocates a fresh 0B shell (remainingBudget = 40_000B),
                //     and cold F0 (40_000B == budget, tag=2 rejected) hits rejectedBytes >= phase3SlaveBudgetBytes
                //     and evicts F0 immediately.
                execute("CREATE TABLE p3v11_sh0 (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO p3v11_sh0 VALUES ('2025-06-03T00:00:00Z')");
                drainWalQueue();
                execute("ALTER TABLE p3v11_sh0 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("ALTER TABLE p3v11_sh0 ADD COLUMN id INT");
                execute("ALTER TABLE p3v11_sh0 ADD COLUMN k INT");
                execute("ALTER TABLE p3v11_sh0 ADD COLUMN u INT");
                execute("ALTER TABLE p3v11_sh0 ADD COLUMN tag INT");
                execute("""
                        INSERT INTO p3v11_sh0
                        SELECT ('2025-06-02T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               (10_000 + x)::INT,
                               CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END,
                               100::INT, 2::INT
                        FROM long_sequence(2_500)
                        """);
                execute("""
                        INSERT INTO p3v11_sh0
                        SELECT ('2025-06-04T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               (20_000 + x)::INT,
                               CASE WHEN x <= 2 THEN NULL::INT ELSE 99::INT END,
                               CASE WHEN x <= 2 THEN 5::INT ELSE 100::INT END,
                               NULL::INT
                        FROM long_sequence(2_000)
                        """);
                execute("""
                        INSERT INTO p3v11_sh0
                        SELECT ('2025-06-05T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               (30_000 + x)::INT,
                               CASE WHEN x <= 4 THEN NULL::INT ELSE 99::INT END,
                               CASE WHEN x <= 4 THEN 5::INT ELSE 100::INT END,
                               NULL::INT
                        FROM long_sequence(2_000)
                        """);
                execute("""
                        INSERT INTO p3v11_sh0
                        SELECT ('2025-06-06T00:00:00Z'::TIMESTAMP + (x - 1) * 1_000L),
                               (40_000 + x)::INT, 99::INT, 100::INT, NULL::INT
                        FROM long_sequence(2_000)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3v11_sh0 CONVERT PARTITION TO PARQUET WHERE ts < '2025-06-03'");
                execute("ALTER TABLE p3v11_sh0 CONVERT PARTITION TO PARQUET WHERE ts >= '2025-06-04'");
                drainWalQueue();
                execute("CREATE TABLE p3v11_cc0 (k INT, tag INT)");
                execute("INSERT INTO p3v11_cc0 VALUES (NULL::INT, NULL::INT)");
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 40_000L);
                final String sh0Sql = "SELECT a.v, b.id FROM p3v11_ca a RIGHT JOIN p3v11_sh0 b ON a.v > b.u "
                        + "JOIN p3v11_cc0 c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag";
                assertQuery(sh0Sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tid
                                null\tnull
                                """);
                try (RecordCursorFactory factory = compile(sh0Sql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(1));
                    Assert.assertEquals("oversized rejected cold frame 0 must be evicted immediately",
                            -1L, slavePool.getFrameRetainedBytes(0));
                    Assert.assertFalse(cursor.hasNext());
                }

                // 4) Mixed ALTER COLUMN TYPE Parquet partitions (INT->VARCHAR + native VARCHAR, and
                //    multi-step STRING->VARCHAR->INT where all 3 Parquet partitions carry distinct
                //    sourceColumnTypes -STRING, -VARCHAR, and none) across Phase 3 frame switches.
                execute("CREATE TABLE p3v11_tcm (k INT, v VARCHAR)");
                execute("INSERT INTO p3v11_tcm SELECT 1::INT, '1' FROM long_sequence(20)");
                execute("CREATE TABLE p3v11_tcs (id INT, k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 4; d++) {
                    execute("INSERT INTO p3v11_tcs VALUES (" + (d + 1) + ", NULL, " + (d == 1 ? 1 : 2)
                            + ", ('2025-02-01T00:00:00Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L))");
                }
                drainWalQueue();
                execute("ALTER TABLE p3v11_tcs CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("ALTER TABLE p3v11_tcs ALTER COLUMN u TYPE VARCHAR");
                drainWalQueue();
                for (int d = 4; d < 6; d++) {
                    execute("INSERT INTO p3v11_tcs VALUES (" + (d + 1) + ", NULL, '" + (d == 4 ? "1" : "2")
                            + "', ('2025-02-01T00:00:00Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L))");
                }
                drainWalQueue();
                execute("ALTER TABLE p3v11_tcs CONVERT PARTITION TO PARQUET WHERE ts >= '2025-02-05'");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256L * 1024L);
                assertQuery("SELECT b.id, b.u FROM p3v11_tcm m RIGHT JOIN p3v11_tcs b ON m.v <> b.u WHERE m.k = b.k ORDER BY b.id")
                        .noLeakCheck()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                id\tu
                                2\t1
                                5\t1
                                """);
                execute("CREATE TABLE p3v11_ms (id INT, k INT, u STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO p3v11_ms VALUES (1, NULL, '42', '2025-07-01T00:00:00Z'), (2, NULL, '5', '2025-07-01T00:00:01Z')");
                drainWalQueue();
                execute("ALTER TABLE p3v11_ms CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("ALTER TABLE p3v11_ms ALTER COLUMN u TYPE VARCHAR");
                drainWalQueue();
                execute("INSERT INTO p3v11_ms VALUES (3, NULL, '77', '2025-07-02T00:00:00Z'), (4, NULL, '3', '2025-07-02T00:00:01Z')");
                drainWalQueue();
                execute("ALTER TABLE p3v11_ms CONVERT PARTITION TO PARQUET WHERE ts >= '2025-07-02'");
                drainWalQueue();
                execute("ALTER TABLE p3v11_ms ALTER COLUMN u TYPE INT");
                drainWalQueue();
                execute("INSERT INTO p3v11_ms VALUES (5, NULL, 99, '2025-07-03T00:00:00Z')");
                drainWalQueue();
                execute("ALTER TABLE p3v11_ms CONVERT PARTITION TO PARQUET WHERE ts >= '2025-07-03'");
                drainWalQueue();
                assertQuery("SELECT b.id, b.u FROM p3v11_ca m RIGHT JOIN p3v11_ms b ON m.v > b.u WHERE m.k = b.k ORDER BY b.id")
                        .noLeakCheck()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                id\tu
                                1\t42
                                3\t77
                                5\t99
                                """);

                // 5) Geometric power-of-two shrinkPhase3BatchIfPending() compaction & shrink under
                //    MemoryTracker pressure (Light & Full-Fat): once headroom drops so allowedBytes < existingBytes,
                //    phase3Batch compacts immediately on crossing power-of-two boundaries (O(log D) reallocs,
                //    never O(D) per-row reallocs) and shrinks to <= 512B before emitting the final deferred batch.
                executeWithoutQueryMemoryLimit("CREATE TABLE p3v11_tm (k INT, v INT)");
                executeWithoutQueryMemoryLimit("INSERT INTO p3v11_tm SELECT 1::INT, 10::INT FROM long_sequence(20)");
                executeWithoutQueryMemoryLimit("CREATE TABLE p3v11_ts (id INT, k INT, u INT)");
                executeWithoutQueryMemoryLimit("""
                        INSERT INTO p3v11_ts
                        SELECT x::INT, NULL::INT, CASE WHEN x <= 2_048 THEN 5 ELSE 100 END
                        FROM long_sequence(2_410)
                        """);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024L * 1024L);
                    final String shrinkSql = isFullFat
                            ? "SELECT m.v, s.id FROM p3v11_tm m RIGHT JOIN p3v11_ts s ON m.v > s.u WHERE m.k = s.k"
                            : "SELECT m.v, s.id FROM p3v11_tm m RIGHT JOIN (SELECT * FROM p3v11_ts ORDER BY id DESC) s ON m.v > s.u WHERE m.k = s.k";
                    try (RecordCursorFactory factory = compile(shrinkSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertPlanContains(factory, "impliedKey: true");
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        // Row 1 grows phase3Batch to 8_192B and defers the remaining 361 survivors.
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2_049, cursor.getRecord().getInt(1));
                        final long usedAtRow1 = tracker.getUsed();
                        // Reserve remaining headroom so rawAvailable == 0 -> allowedBytes = 512B < 8_192B.
                        final long fillerBytes = tracker.getAvailableBytes();
                        Assert.assertTrue(fillerBytes > 0L);
                        long fillerPtr = Unsafe.malloc(fillerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                        try {
                            Assert.assertEquals(0L, tracker.getAvailableBytes());
                            final long reallocsBefore = Unsafe.getReallocCount();
                            // Row 2 compacts & shrinks deferred slice immediately (releasing 4KB on row 2).
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2_050, cursor.getRecord().getInt(1));
                            final long usedAtRow2ExFiller = tracker.getUsed() - fillerBytes;
                            Assert.assertTrue("expected immediate deferred compaction shrink on row 2 (fullFat=" + isFullFat
                                            + ", row1=" + usedAtRow1 + ", row2=" + usedAtRow2ExFiller + ")",
                                    usedAtRow1 - usedAtRow2ExFiller >= 4_096L);
                            int count = 2;
                            while (cursor.hasNext()) {
                                count++;
                                if (count == 362) {
                                    // Final deferred batch shrinks to <= 512B BEFORE emitting row 362.
                                    final long usedAtFinalExFiller = tracker.getUsed() - fillerBytes;
                                    Assert.assertTrue("expected >= 7_680B released before final deferred row (fullFat=" + isFullFat
                                                    + ", released=" + (usedAtRow1 - usedAtFinalExFiller) + ")",
                                            usedAtRow1 - usedAtFinalExFiller >= 7_680L);
                                }
                            }
                            Assert.assertEquals(362, count);
                            final long reallocDelta = Unsafe.getReallocCount() - reallocsBefore;
                            Assert.assertTrue("expected O(log D) geometric reallocs (<= 16), got " + reallocDelta
                                    + " (fullFat=" + isFullFat + ")", reallocDelta <= 16L);
                        } finally {
                            Unsafe.free(fillerPtr, fillerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                        }
                    }
                    // Also verify rowCap == 1 drain (available < 8_192B -> allowedBytes < 512B) stays O(log D)
                    // instead of reallocating on every deferred row.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024L * 1024L);
                    try (RecordCursorFactory factory = compile(shrinkSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2_049, cursor.getRecord().getInt(1));
                        final long fillerBytes = tracker.getAvailableBytes();
                        long fillerPtr = Unsafe.malloc(fillerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                        try {
                            // Shrink once at 512 -> 4_096B, then reserve the freed 4_096B so rawAvailable == 0
                            // with existingBytes == 4_096B -> available == 4_096B < 8_192B -> rowCap == 1.
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2_050, cursor.getRecord().getInt(1));
                            final long extraFillerBytes = tracker.getAvailableBytes();
                            Assert.assertTrue(extraFillerBytes >= 4_096L);
                            long extraFillerPtr = Unsafe.malloc(extraFillerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                            try {
                                final long reallocsBefore = Unsafe.getReallocCount();
                                int count = 2;
                                while (cursor.hasNext()) {
                                    count++;
                                }
                                Assert.assertEquals(362, count);
                                final long reallocDelta = Unsafe.getReallocCount() - reallocsBefore;
                                Assert.assertTrue("expected O(log D) geometric reallocs on rowCap==1 drain (<= 12), got "
                                        + reallocDelta + " (fullFat=" + isFullFat + ")", reallocDelta <= 12L);
                            } finally {
                                Unsafe.free(extraFillerPtr, extraFillerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                            }
                        } finally {
                            Unsafe.free(fillerPtr, fillerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedQueryMemLimit);
            }
        });
    }

    @Test
    public void testPhase3InterpolationSampleByAsOfLtRewindAndPoolRecording() throws Exception {
        // Covers:
        // 1) InterpolationGroupByFunction forwarding isStableWithinExecution()/isNonDeterministic()
        //    so non-keyed SAMPLE BY ... FILL(LINEAR, NULL) with volatile aggregates stays single-row.
        // 2) AsOfJoinRecordCursorFactory and LtJoinRecordCursorFactory toTop() rebinding record to
        //    joinKeyMapA after odd map evacuations (direct rewind + implied-key Phase 3 Case D1).
        // 3) AsyncTopKRecordCursor.buildChain() preserving known-decoded-bytes recording across
        //    initMemoryPools(..., SCATTERED) and EncodedSortLight DESC preserving known bytes across
        //    dense setRecordAtRows().
        // 4) CREATE MATERIALIZED VIEW / CREATE LIVE VIEW backward compatibility for list(),
        //    timestamp_shuffle(), and rnd_bin(1, 10, 1).
        assertMemoryLeak(() -> {
            // 1) Non-keyed SAMPLE BY ... FILL(LINEAR, NULL) with volatile systimestamp() / sysdate():
            //    factory must report isStableAcrossRewinds() == false and match single-row BASE parity.
            final long baseMicros = 1_700_000_000_000_000L;
            execute("CREATE TABLE p3v9_sb_t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p3v9_sb_t VALUES ('2025-01-01T00:00:00.000000Z', 10), ('2025-01-01T00:00:01.000000Z', 20)");
            execute("CREATE TABLE p3v9_sb_b (id INT, k TIMESTAMP, cutoff LONG)");
            final long cutoff = baseMicros + 9_500L;
            execute("INSERT INTO p3v9_sb_b SELECT (x - 1)::INT, NULL::TIMESTAMP, " + cutoff + "L FROM long_sequence(8)");
            final String sbMaster = "SELECT ts, sum(systimestamp()::LONG) v1, sum(x) v2 FROM p3v9_sb_t SAMPLE BY 1s FILL(LINEAR, NULL)";
            try (RecordCursorFactory mFactory = compile(sbMaster, false)) {
                Assert.assertFalse("SAMPLE BY FILL(LINEAR, NULL) with systimestamp() must report isStableAcrossRewinds() == false",
                        mFactory.isStableAcrossRewinds());
            }
            // Also verify InterpolationGroupByFunction forwards isStableWithinExecution() when
            // isNonDeterministic() == false && isRandom() == false (timestamp_shuffle).
            final String sbStableFalseMaster = "SELECT ts, max(timestamp_shuffle('2020-01-01', '2020-01-02')::LONG) v1, sum(x) v2 "
                    + "FROM p3v9_sb_t SAMPLE BY 1s FILL(LINEAR, NULL)";
            try (RecordCursorFactory mFactory = compile(sbStableFalseMaster, false)) {
                Assert.assertFalse("SAMPLE BY FILL(LINEAR, NULL) with timestamp_shuffle() must report isStableAcrossRewinds() == false",
                        mFactory.isStableAcrossRewinds());
            }
            final AtomicLong sbClockCalls = new AtomicLong();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public long getMicrosecondTimestamp() {
                    return baseMicros + sbClockCalls.incrementAndGet() * 1_000L;
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String modeSuffix = isFullFat ? "" : " Light";
                    for (String joinWord : new String[]{"RIGHT", "FULL"}) {
                        final String expectedOp = joinWord.equals("RIGHT")
                                ? "Hash Right Outer Join" + modeSuffix
                                : "Hash Full Outer Join" + modeSuffix;
                        final String sbSql = "SELECT m.ts, m.v2, b.id FROM (" + sbMaster + ") m " + joinWord
                                + " JOIN p3v9_sb_b b ON m.v1 > b.cutoff WHERE m.ts = b.k ORDER BY 3";
                        // Phase 2 does 0 clock evals on non-NULL m.ts; Phase 3 scans 2 rows for each
                        // of the 3 survivors (ticks 1..6 <= 9.5k -> survive), then matches row 4 at
                        // tick 10 (> 9.5k), rows 5..8 at ticks 11..14 -> exact 14 calls, 3 survivors.
                        final String expectedRows = isFullFat
                                ? "ts\tv2\tid\n\tnull\t0\n\tnull\t1\n\tnull\t2\n"
                                : "ts\tv2\tid\n\tnull\t5\n\tnull\t6\n\tnull\t7\n";
                        assertQueryWithEvalCount(sbSql, isFullFat, ctx, expectedOp, sbClockCalls, 14L, expectedRows);
                    }
                }
            }

            // 2) AsOfJoinRecordCursorFactory & LtJoinRecordCursorFactory toTop() after odd evacuations:
            //    direct rewind Pass 1 == Pass 2 AND implied-key Phase 3 matches oracle across Case D1.
            final long savedEvacThreshold = configuration.getSqlAsOfJoinMapEvacuationThreshold();
            try {
                setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD, 2L);
                execute("CREATE TABLE p3v9_asof_a (ts TIMESTAMP, k INT, c_key INT) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO p3v9_asof_a VALUES
                        ('2024-01-01T00:00:01.000000Z', 1, 1),
                        ('2024-01-01T00:00:02.000000Z', 2, 2),
                        ('2024-01-01T00:00:04.000000Z', 3, 3),
                        ('2024-01-01T00:00:05.000000Z', 4, 4)
                        """);
                execute("CREATE TABLE p3v9_asof_b (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO p3v9_asof_b VALUES
                        ('2024-01-01T00:00:00.500000Z', 1, -100),
                        ('2024-01-01T00:00:01.500000Z', 2, -50),
                        ('2024-01-01T00:00:03.500000Z', 3, -100),
                        ('2024-01-01T00:00:04.500000Z', 4, -100)
                        """);
                execute("CREATE TABLE p3v9_asof_c (id INT, c_key INT, u INT)");
                execute("""
                        INSERT INTO p3v9_asof_c VALUES
                        (201, NULL, 10), (202, NULL, 10), (203, NULL, 10), (204, NULL, 10),
                        (101, NULL, -60), (102, NULL, -60), (103, NULL, -60), (104, NULL, -60),
                        (301, NULL, 10),
                        (1, NULL, -10), (2, NULL, -10), (3, NULL, -10),
                        (999, 1, -200)
                        """);
                for (String tsJoin : new String[]{"ASOF", "LT"}) {
                    final String rhs = "(SELECT ts, k, last(v) v FROM p3v9_asof_b SAMPLE BY 100T ALIGN TO FIRST OBSERVATION)";
                    // Odd-evacuation direct rewind: with threshold=2, row 1 fills mapA (size 1) and
                    // row 2 inserts dangling k=2 (size 2) -> evacuation #1 (odd, currentJoinKeyMap = joinKeyMapB).
                    final String directSql = "SELECT a.c_key, r.v FROM (SELECT * FROM p3v9_asof_a LIMIT 2) a "
                            + tsJoin + " JOIN " + rhs + " r ON (k) TOLERANCE 1s";
                    assertQuery(directSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(tsJoin.equals("ASOF") ? "AsOf Join" : "Lt Join")
                            .returns("""
                                    c_key\tv
                                    1\t-100
                                    2\t-50
                                    """);
                    // Case D1: early-stop at row 2 leaves 1 (odd) evacuation and full 4-row scan
                    // leaves 3 (odd) evacuations before toTop(); without rebinding record -> joinKeyMapA,
                    // Pass 2 reads stale joinKeyMapB and corrupts rows.
                    final String joinMaster = "SELECT a.c_key, r.v FROM p3v9_asof_a a " + tsJoin + " JOIN " + rhs + " r ON (k) TOLERANCE 1s";
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        for (String outerKw : new String[]{"RIGHT", "FULL"}) {
                            final String outerSql = "SELECT m.c_key, c.id FROM (" + joinMaster + ") m "
                                    + outerKw + " JOIN " + (isFullFat ? "p3v9_asof_c" : "(SELECT * FROM p3v9_asof_c ORDER BY id DESC)")
                                    + " c ON m.v > c.u WHERE m.c_key = c.c_key ORDER BY 1, 2";
                            assertQuery(outerSql)
                                    .noLeakCheck()
                                    .fullFatJoins(isFullFat)
                                    .withPlanContaining("impliedKey: true")
                                    .returns("""
                                            c_key\tid
                                            null\t1
                                            null\t2
                                            null\t3
                                            null\t201
                                            null\t202
                                            null\t203
                                            null\t204
                                            null\t301
                                            1\t999
                                            """);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD, savedEvacThreshold);
            }

            // 3) AsyncTopKRecordCursor.buildChain() preserves known-decoded-bytes recording across
            //    initMemoryPools(..., SCATTERED), and EncodedSortLight DESC preserves known bytes
            //    across dense setRecordAtRows(). Also verifies cursor.toTop() before !isMapBuilt
            //    re-enables recording on the slave pool.
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                execute("CREATE TABLE p3v9_m (k INT, v INT)");
                execute("INSERT INTO p3v9_m SELECT (1 + (x % 10))::INT, 10::INT FROM long_sequence(10)");
                execute("CREATE TABLE p3v9_pq (id INT, k INT, u INT, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String pad = "x".repeat(64);
                for (int d = 0; d < 16; d++) {
                    execute("INSERT INTO p3v9_pq "
                            + "SELECT (" + (d * 100) + " + x)::INT, CASE WHEN x <= 2 THEN NULL::INT ELSE 99::INT END, "
                            + "(100 + " + d + ")::INT, '" + pad + "', "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(100)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3v9_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 128L * 1024L);

                // 3a) AsyncTopK Parquet slave: buildChain() keeps recording active and records known bytes.
                final String topKSql = "SELECT count(b.id) FROM (SELECT k, v FROM p3v9_m WHERE test_latched_counter()) m "
                        + "RIGHT JOIN (SELECT id, k, u, pad FROM p3v9_pq ORDER BY u LIMIT 1_600) b ON m.v > b.u WHERE m.k = b.k";
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(topKSql, false);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertPlanContains(factory, "Async Top K");
                        assertPlanContains(factory, "impliedKey: true");
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(32L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("AsyncTopK slave pool must keep known-bytes recording active after buildChain()",
                                slavePool.isRecordingKnownDecodedBytes());
                        Assert.assertTrue("AsyncTopK slave pool must record known decoded bytes on frame 0",
                                slavePool.getKnownFrameDecodedBytes(0) > 0L);
                    }
                    // Without known-bytes recording, 16 cold frames break to >= 16 Phase-3 batches (>= 170 evals);
                    // with known bytes under 128KB budget, multiple ~12KB frames co-batch (< 120 evals).
                    final int topKEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected multi-frame batching on AsyncTopK Parquet slave (< 120 master evals), got " + topKEvals,
                            topKEvals < 120);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // 3b) EncodedSortLight DESC Parquet slave: dense setRecordAtRows() preserves known bytes
                //     on trailing warm-then-evicted frames (known[15] > 0) and avoids 1-frame collapse.
                final String sortDescSql = "SELECT count(b.id) FROM (SELECT k, v FROM p3v9_m WHERE test_latched_counter()) m "
                        + "RIGHT JOIN (SELECT id, k, u, pad FROM p3v9_pq ORDER BY u DESC) b ON m.v > b.u WHERE m.k = b.k";
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(sortDescSql, false);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertPlanContains(factory, "Encode sort light");
                        assertPlanContains(factory, "impliedKey: true");
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(32L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("EncodedSortLight DESC must retain known decoded bytes for warm-then-evicted frame 15",
                                slavePool.getKnownFrameDecodedBytes(15) > 0L);
                    }
                    final int sortEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected multi-frame batching on EncodedSortLight DESC (< 120 master evals), got " + sortEvals,
                            sortEvals < 120);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // 3c) toTop() before !isMapBuilt re-enables known-decoded-bytes recording on the slave pool.
                final String toTopSql = "SELECT b.id FROM p3v9_m m RIGHT JOIN p3v9_pq b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(toTopSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    slavePool.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
                    slavePool.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                    Assert.assertFalse(slavePool.isRecordingKnownDecodedBytes());
                    cursor.toTop();
                    Assert.assertTrue("toTop() before buildSlaveMap() must re-enable known-decoded-bytes recording",
                            slavePool.isRecordingKnownDecodedBytes());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

            // 4) Backward compatibility: list(), timestamp_shuffle(), and rnd_bin(1, 10, 1) remain
            //    accepted in MATERIALIZED VIEW / LIVE VIEW and keep prior random-access support.
            execute("CREATE TABLE p3v9_mv_src (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO p3v9_mv_src VALUES ('2025-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("""
                    CREATE MATERIALIZED VIEW p3v9_mv_list AS
                    SELECT ts, count() c FROM p3v9_mv_src WHERE list('a', 'b') IS NOT NULL SAMPLE BY 1h
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW p3v9_mv_shuf AS
                    SELECT ts, max(timestamp_shuffle('2020-01-01', '2020-01-02')) s FROM p3v9_mv_src SAMPLE BY 1h
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW p3v9_mv_bin AS
                    SELECT ts, sum(length(rnd_bin(1, 10, 1))) b FROM p3v9_mv_src SAMPLE BY 1h
                    """);
            execute("""
                    CREATE LIVE VIEW p3v9_lv_list FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, count() OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) c
                    FROM p3v9_mv_src WHERE list('a', 'b') IS NOT NULL
                    """);
            execute("""
                    CREATE LIVE VIEW p3v9_lv_shuf FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, count() OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) c,
                           timestamp_shuffle('2020-01-01', '2020-01-02') s
                    FROM p3v9_mv_src
                    """);
            execute("""
                    CREATE LIVE VIEW p3v9_lv_bin FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, count() OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) c,
                           length(rnd_bin(1, 10, 1)) b
                    FROM p3v9_mv_src
                    """);
            try (RecordCursorFactory f = compile("SELECT x, rnd_bin(1, 10, 1) FROM long_sequence(5)", false)) {
                Assert.assertTrue(f.recordCursorSupportsRandomAccess());
                Assert.assertFalse(f.isStableAcrossRewinds());
            }
        });
    }

    @Test
    public void testPhase3JoinKeyFiltersPingPongOrderAndNoMasterScanFastPaths() throws Exception {
        // Verifies:
        // 1) Forward and reverse ping-pong compaction writes (phase3Batch.set(write, rowId))
        //    preserving exact raw emission order in both Light and Full-fat modes
        // 2) Real 3-table JOIN attaching joinKeyFilters during Phase 3 batch collection on both
        //    native and tight-budget Parquet slaves (plus all-NULL master joinKeyFilters rejection)
        // 3) Single-candidate S_null == 1 scalar resolution (including NULL-key master row skip)
        // 4) No-master-scan fast paths (empty master, all-NULL master, master-only ON, slave-only ON)
        assertMemoryLeak(() -> {
            // 1. Ping-pong forward & reverse compaction writes:
            //    LIFO slave chain is [id=7(110), 6(60), 5(100), 4(40), 3(90), 2(10), 1(80)].
            //    Master v=20 (reverse) kills u=10; v=65 (forward!) kills u=60 and u=40, compacting
            //    100, 90, 80 via phase3Batch.set(write, rowId); v=95 (reverse) kills u=80, 90.
            execute("CREATE TABLE p3j_a (k1 INT, k2 INT, v INT)");
            execute("INSERT INTO p3j_a VALUES (1, 10, 20), (2, 10, 65), (3, 10, 95)");

            execute("CREATE TABLE p3j_b (id INT, k1 INT, k2 INT, u INT)");
            execute("""
                    INSERT INTO p3j_b VALUES
                    (1, null, null, 80),
                    (2, null, null, 10),
                    (3, null, null, 90),
                    (4, null, null, 40),
                    (5, null, null, 100),
                    (6, null, null, 60),
                    (7, null, null, 110),
                    (8, 1, 10, 5)
                    """);

            final String compositeSql = "SELECT a.v, b.id FROM p3j_a a FULL JOIN p3j_b b ON a.v > b.u WHERE a.k1 = b.k1 AND a.k2 = b.k2";
            final String expectedOddLight = """
                    v\tid
                    20\t8
                    null\t7
                    null\t5
                    """;
            final String expectedOddFullFat = """
                    v\tid
                    20\t8
                    null\t5
                    null\t7
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(compositeSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns(isFullFat ? expectedOddFullFat : expectedOddLight);
            }

            // Add a 4th non-NULL master row (v=105 -> even master count: forward pass kills u=100, keeps id=7).
            execute("INSERT INTO p3j_a VALUES (4, 10, 105)");
            final String expectedEven = """
                    v\tid
                    20\t8
                    null\t7
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(compositeSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedEven);
            }

            // 2. Real 3-table JOIN attaching joinKeyFilters to the implied-key outer join:
            //    c only contains tag = 1, so joinKeyFilters rejects slave rows with tag != 1
            //    during collectPhase3Batch() and shouldEmitUnmatchedSlaveNoMasterScan().
            execute("CREATE TABLE p3j_3a (k INT, v INT)");
            execute("INSERT INTO p3j_3a VALUES (1, 50), (2, 60)");
            execute("CREATE TABLE p3j_3b (id INT, k INT, tag INT, u INT)");
            execute("""
                    INSERT INTO p3j_3b VALUES
                    (1, null, 1, 100),
                    (2, null, 2, 100),
                    (3, null, 1, 10),
                    (4, null, 2, 200),
                    (5, null, 1, 200),
                    (6, 1, 1, 5)
                    """);
            execute("CREATE TABLE p3j_3c (k INT, tag INT)");
            execute("INSERT INTO p3j_3c VALUES (NULL, 1), (1, 1)");

            final String threeWaySql = "SELECT a.v, b.id FROM p3j_3a a FULL JOIN p3j_3b b ON a.v > b.u JOIN p3j_3c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag";
            final String expected3WayLight = """
                    v\tid
                    50\t6
                    null\t5
                    null\t1
                    """;
            final String expected3WayFullFat = """
                    v\tid
                    50\t6
                    null\t1
                    null\t5
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(threeWaySql + " ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                v\tid
                                null\t1
                                null\t5
                                50\t6
                                """);
                try (RecordCursorFactory factory = compile(threeWaySql, isFullFat)) {
                    assertPlanContains(factory, "impliedKey: true");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int pass = 0; pass < 2; pass++) {
                            if (pass == 1) {
                                cursor.toTop();
                            }
                            final StringSink sink = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            TestUtils.assertEquals(isFullFat ? expected3WayFullFat : expected3WayLight, sink.toString());
                        }
                    }
                }
            }

            // All-NULL master with 3-table joinKeyFilters rejecting tag=2 in no-master-scan fast path.
            execute("CREATE TABLE p3j_3a_allnull (k INT, v INT)");
            execute("INSERT INTO p3j_3a_allnull VALUES (NULL, 5), (NULL, 6)");
            final String threeWayAllNullSql = "SELECT a.v, b.id FROM p3j_3a_allnull a FULL JOIN p3j_3b b ON a.v > b.u JOIN p3j_3c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag ORDER BY 1, 2";
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(threeWayAllNullSql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                v\tid
                                null\t1
                                null\t3
                                null\t5
                                """);
            }

            // Tight-budget Parquet 3-table joinKeyFilters: alternating matching (tag=1) and
            // rejected (tag=2) Parquet frames under 64KB and 0B budgets.
            execute("CREATE TABLE p3j_pq_3b (id INT, k INT, tag INT, u INT, p1 LONG, p2 LONG, p3 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3j_pq_3b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN (((x - 1) / 256) % 3) = 0 THEN 1::INT ELSE 2::INT END,
                           100::INT, x, x * 2, x * 3,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 256) * 86_400_000_000L + ((x - 1) % 256) * 1_000L)
                    FROM long_sequence(12 * 256)
                    """);
            execute("ALTER TABLE p3j_pq_3b CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            final String threeWayPqSql = "SELECT count(a.v), count(b.id), count() FROM p3j_3a a FULL JOIN p3j_pq_3b b ON a.v > b.u JOIN p3j_3c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag";
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                for (long budget : new long[]{64L * 1024L, 0L}) {
                    setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, budget);
                    assertQuery(threeWayPqSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2
                                    0\t1024\t1024
                                    """);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

            // 3. Single candidate (S_null == 1) without LIMIT routes directly to resolvePhase3SingleRow,
            //    skipping NULL-key master rows cleanly in both Light and Full-fat.
            execute("CREATE TABLE p3j_single_m (k INT, v INT)");
            execute("INSERT INTO p3j_single_m VALUES (NULL, 5), (1, 10), (2, 20)");
            execute("CREATE TABLE p3j_single_b (id INT, k INT, u INT)");
            execute("INSERT INTO p3j_single_b VALUES (1, NULL, 100)");
            final String singleCandidateSql = "SELECT m.v, b.id FROM p3j_single_m m FULL JOIN p3j_single_b b ON m.v > b.u WHERE m.k = b.k";
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(singleCandidateSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                v\tid
                                5\tnull
                                null\t1
                                """);
            }

            // 4. No-master-scan fast paths (empty master, all-NULL master, master-only ON,
            //    slave-only ON with both surviving and suppressed rows in Light and Full-fat).
            execute("CREATE TABLE p3j_empty (k INT, v INT)");
            execute("CREATE TABLE p3j_allnull (k INT, v INT)");
            execute("INSERT INTO p3j_allnull VALUES (NULL, 5), (NULL, 6)");
            execute("CREATE TABLE p3j_bs (id INT, k INT, u INT)");
            execute("INSERT INTO p3j_bs VALUES (1, NULL, 100), (2, NULL, 200), (3, NULL, 20)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                // Empty master emits all unmatched NULL-key slave rows.
                assertQuery("SELECT a.v, b.id FROM p3j_empty a FULL JOIN p3j_bs b ON a.v > b.u WHERE a.k = b.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                v\tid
                                null\t1
                                null\t2
                                null\t3
                                """);

                // All-NULL master with general ON and master-only ON.
                final String[] allNullFastPathSqls = {
                        "SELECT a.v, b.id FROM p3j_allnull a FULL JOIN p3j_bs b ON a.v > b.u WHERE a.k = b.k ORDER BY 1, 2",
                        "SELECT a.v, b.id FROM p3j_allnull a FULL JOIN p3j_bs b ON a.v > 100 WHERE a.k = b.k ORDER BY 1, 2",
                };
                for (String sql : allNullFastPathSqls) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .returns("""
                                    v\tid
                                    null\t1
                                    null\t2
                                    null\t3
                                    5\tnull
                                    6\tnull
                                    """);
                }

                // Slave-only ON (b.u < 50): id=3 satisfies ON against all master rows (matched),
                // id=1 and id=2 fail ON (emitted as unmatched slave rows without scanning master).
                assertQuery("SELECT a.v, b.id FROM p3j_allnull a FULL JOIN p3j_bs b ON b.u < 50 WHERE a.k = b.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                v\tid
                                null\t1
                                null\t2
                                5\t3
                                6\t3
                                """);
            }
        });
    }

    @Test
    public void testPhase3LazyScatteredHintOnParquetMaster() throws Exception {
        // Verifies resolvePhase3SingleRow() lazily upgrades a multi-partition Parquet master from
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
                            cursor.collectFrameMemoryPools(pools);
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
                        cursor.collectFrameMemoryPools(pools);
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
                    cursor.collectFrameMemoryPools(pools);
                    Assert.assertEquals(0, pools.size());
                }
            }
        });
    }

    @Test
    public void testPhase3LimitedIterationGeometricRampAndToTop() throws Exception {
        // Exercises online 2x Phase 3 batch doubling (1 -> 1 -> 2 -> 4 -> ...),
        // single-row scalar resolution for LIMIT 1, skipRows() clamping for LIMIT K,
        // leading suppressed rows followed by survivors, mid-Phase-3 toTop() reset, and
        // post-exhaustion hasNext() idempotency in Light and Full-fat.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3l_m (k INT, v INT)");
            execute("INSERT INTO p3l_m SELECT (1 + (x % 50))::INT, 50::INT FROM long_sequence(500)");

            // Place 3 suppressed rows at BOTH ends (id 1..3 and 498..500) so both Light (LIFO
            // LongChain: 500 down to 1) and Full-fat (FIFO RecordChain: 1 up to 500) encounter
            // leading suppressed candidates on cap=1 before emitting survivors (494 total).
            execute("CREATE TABLE p3l_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3l_b
                    SELECT x::INT, NULL::INT, CASE WHEN x <= 3 OR x >= 498 THEN 10 ELSE 100 END
                    FROM long_sequence(500)
                    """);

            final String lim1Sql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k LIMIT 1";
            final String lim5Sql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k LIMIT 5";
            final String lim17Sql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k LIMIT 17";
            final String lim22Sql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k LIMIT 22";
            final String limOffsetSql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k LIMIT 10, 15";
            final String limHugeHiSql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k LIMIT 490, 9_223_372_036_854_775_807";
            // Outer WHERE filter over FULL JOIN + LIMIT does not push remaining rows via skipRows(),
            // so online 2x doubling keeps total evaluated rows < 2x of the rows consumed.
            final String outerFilterLimSql = "SELECT * FROM (SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k) WHERE id % 2 = 0 LIMIT 6";

            for (boolean isFullFat : new boolean[]{false, true}) {
                // Light emits LIFO (497, 496, ...); Full-fat emits FIFO (4, 5, ...).
                final int startId = isFullFat ? 4 : 497;
                final int step = isFullFat ? 1 : -1;
                final String expected1 = "v\tid\nnull\t" + startId + "\n";
                final StringBuilder expected5 = new StringBuilder("v\tid\n");
                for (int i = 0; i < 5; i++) {
                    expected5.append("null\t").append(startId + i * step).append('\n');
                }
                final StringBuilder expected22 = new StringBuilder("v\tid\n");
                for (int i = 0; i < 22; i++) {
                    expected22.append("null\t").append(startId + i * step).append('\n');
                }
                final StringBuilder expectedOffset = new StringBuilder("v\tid\n");
                for (int i = 10; i < 15; i++) {
                    expectedOffset.append("null\t").append(startId + i * step).append('\n');
                }
                final StringBuilder expectedHugeHi = new StringBuilder("v\tid\n");
                for (int i = 490; i < 494; i++) {
                    expectedHugeHi.append("null\t").append(startId + i * step).append('\n');
                }
                final StringBuilder expectedOuterFilter = new StringBuilder("v\tid\n");
                for (int i = 0, emitted = 0; emitted < 6; i++) {
                    final int id = startId + i * step;
                    if (id % 2 == 0) {
                        expectedOuterFilter.append("null\t").append(id).append('\n');
                        emitted++;
                    }
                }

                for (String[] pair : new String[][]{
                        {lim1Sql, expected1},
                        {lim5Sql, expected5.toString()},
                        {lim22Sql, expected22.toString()},
                        {limOffsetSql, expectedOffset.toString()},
                        {limHugeHiSql, expectedHugeHi.toString()},
                        {outerFilterLimSql, expectedOuterFilter.toString()},
                }) {
                    assertQuery(pair[0])
                            .noLeakCheck()
                            .noRandomAccess()
                            .fullFatJoins(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .returns(pair[1]);
                }

                // Compare work: LIMIT 1 must do far fewer circuit-breaker checks than reading all 494 rows,
                // and LIMIT 17 must clamp its final batch via skipRows (17 emitted rows, not 29).
                final long[] lim1Stats = countRowsAndBreakerChecks(lim1Sql, isFullFat);
                final long[] lim17Stats = countRowsAndBreakerChecks(lim17Sql, isFullFat);
                final long[] lim22Stats = countRowsAndBreakerChecks(lim22Sql, isFullFat);
                final long[] fullStats = countRowsAndBreakerChecks(
                        "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k",
                        isFullFat
                );
                Assert.assertEquals(1L, lim1Stats[0]);
                Assert.assertEquals(17L, lim17Stats[0]);
                Assert.assertEquals(22L, lim22Stats[0]);
                Assert.assertEquals(494L, fullStats[0]);
                Assert.assertTrue("expected LIMIT 1 checks (" + lim1Stats[1] + ") << full scan (" + fullStats[1]
                        + ") (fullFat=" + isFullFat + ")", lim1Stats[1] * 20L < fullStats[1]);
                // skipRows() clamps survivor batches to remaining LIMIT rows (lim22Sql fails if skipRows() is dropped).
                Assert.assertTrue("expected LIMIT 17 checks (" + lim17Stats[1] + ") bounded (< 17_000) (fullFat="
                        + isFullFat + ")", lim17Stats[1] < 17_000L);
                Assert.assertTrue("expected LIMIT 22 checks (" + lim22Stats[1] + ") bounded near 22*500 (fullFat="
                        + isFullFat + ")", lim22Stats[1] < 20_000L);

                // Leading suppressed prefix of 500 rows before surviving rows with LIMIT 1:
                // online 2x doubling scans the suppressed prefix in O(log S) batches without
                // clamping suppressed retries by phase3RemainingLimitedRows (1) and bounds overshoot.
                execute("DROP TABLE IF EXISTS p3l_b_prefix");
                execute("CREATE TABLE p3l_b_prefix (id INT, k INT, u INT)");
                execute("""
                        INSERT INTO p3l_b_prefix
                        SELECT x::INT, NULL::INT, CASE WHEN x <= 500 OR x >= 1_501 THEN 10 ELSE 100 END
                        FROM long_sequence(2_000)
                        """);
                final String prefixLim1Sql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b_prefix b ON m.v > b.u WHERE m.k = b.k LIMIT 1";
                assertQuery(prefixLim1Sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns("v\tid\nnull\t" + (isFullFat ? 501 : 1_500) + "\n");
                final long[] prefixStats = countRowsAndBreakerChecks(prefixLim1Sql, isFullFat);
                Assert.assertEquals(1L, prefixStats[0]);
                Assert.assertTrue("expected bounded suppressed-prefix LIMIT 1 checks (< 20_000), got "
                        + prefixStats[1] + " (fullFat=" + isFullFat + ")", prefixStats[1] < 20_000L);

                // Filtered serial master + suppressed prefix + LIMIT 1: each master rewind scans all
                // 5_000 rows to find x > 4_950, so without !isLastPhase3BatchEmpty bypassing the
                // LIMIT 1 clamp, 500 suppressed rows execute 500 rewinds (~2_500_000 master filter
                // evals) instead of O(log P) (~85_000 evals).
                final boolean isPrevPar = sqlExecutionContext.isParallelFilterEnabled();
                ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(false);
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    execute("DROP TABLE IF EXISTS p3l_m_filt");
                    execute("CREATE TABLE p3l_m_filt (x LONG, k INT, v INT)");
                    execute("INSERT INTO p3l_m_filt SELECT x, (1 + (x % 20))::INT, 50::INT FROM long_sequence(5_000)");
                    final String filtPrefixSql = "SELECT m.v, b.id FROM (SELECT * FROM p3l_m_filt WHERE test_latched_counter() AND x > 4_950) m "
                            + "FULL JOIN p3l_b_prefix b ON m.v > b.u WHERE m.k = b.k LIMIT 1";
                    try (RecordCursorFactory factory = compile(filtPrefixSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? 501 : 1_500, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int masterFilterEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected O(log P) filtered-master suppressed-prefix evals (< 200_000 vs ~2_500_000), got "
                            + masterFilterEvals + " (fullFat=" + isFullFat + ")", masterFilterEvals < 200_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                    ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(isPrevPar);
                }

                // Mid-Phase-3 toTop() without LIMIT: read 2 rows from resolved batch, rewind, drain all.
                final String fullSql = "SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(fullSql, isFullFat)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(startId, cursor.getRecord().getInt(1));
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(startId + step, cursor.getRecord().getInt(1));
                        cursor.toTop();
                        int count = 0;
                        int expectedId = startId;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(expectedId, cursor.getRecord().getInt(1));
                            expectedId += step;
                            count++;
                        }
                        Assert.assertEquals(494, count);
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }

            // Forward ping-pong compaction (!isReverse pass): master row 0 (v=5) suppresses nothing
            // on the reverse pass, and master row 1 (v=20) suppresses interior rows (u=10) inside a
            // multi-row batch (cap >= 4) on the forward pass while preserving exact emission order.
            execute("CREATE TABLE p3l_fwd_m (k INT, v INT)");
            execute("INSERT INTO p3l_fwd_m VALUES (1, 5), (2, 20)");
            execute("CREATE TABLE p3l_fwd_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3l_fwd_b
                    SELECT x::INT, NULL::INT, CASE WHEN x IN (3, 5, 7) THEN 10 ELSE 30 END
                    FROM long_sequence(10)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String expectedFwd = isFullFat
                        ? "v\tid\nnull\t1\nnull\t2\nnull\t4\nnull\t6\nnull\t8\nnull\t9\nnull\t10\n"
                        : "v\tid\nnull\t10\nnull\t9\nnull\t8\nnull\t6\nnull\t4\nnull\t2\nnull\t1\n";
                assertQuery("SELECT m.v, b.id FROM p3l_fwd_m m FULL JOIN p3l_fwd_b b ON m.v > b.u WHERE m.k = b.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedFwd);
            }
        });
    }

    @Test
    public void testPhase3MemoryTrackerOomFallbackLightAndFullFat() throws Exception {
        // Verifies that Phase 3 batch sizing respects per-query MemoryTracker headroom without
        // failing queries, triggering reclaimer loops, or retaining phase3Batch memory after
        // Phase 3 exhaustion or toTop():
        //   - tight headroom (+256B, +768B): zero-alloc scalar path, 0 reclaims, 0B delta
        //   - moderate headroom (+16KB): capped at <= 1KB (<= 6.25% of remaining), freed on EOF
        //   - generous headroom (+1MB): capped at <= 8KB, freed on EOF and toTop()
        //   - mid-batch headroom drop (injected limit shrink): catches OOM once and latches cap
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE p3m_a (k INT, v INT)");
            // 1 NULL-key row that matches slave id=1 in Phase 2 (so hasNext() pauses right before
            // Phase 3 to measure exact pre-Phase-3 MemoryTracker usage) + 10 non-NULL rows.
            executeWithoutQueryMemoryLimit("""
                    INSERT INTO p3m_a
                    SELECT CASE WHEN x = 1 THEN NULL::INT ELSE x::INT END,
                           CASE WHEN x = 1 THEN 50 ELSE 10 END
                    FROM long_sequence(11)
                    """);

            executeWithoutQueryMemoryLimit("CREATE TABLE p3m_b (id INT, k INT, u INT)");
            // id=1 matched in Phase 2 (50 > 20); id=2..201 unmatched Phase 3 rows.
            executeWithoutQueryMemoryLimit("""
                    INSERT INTO p3m_b
                    SELECT x::INT, NULL::INT, CASE WHEN x = 1 THEN 20 ELSE 100 END
                    FROM long_sequence(201)
                    """);

            final String sql = "SELECT a.v, b.id FROM p3m_a a FULL JOIN p3m_b b ON a.v > b.u WHERE a.k = b.k";
            final StringBuilder expectedLight = new StringBuilder("v\tid\n50\t1\n");
            for (int id = 201; id >= 2; id--) {
                expectedLight.append("null\t").append(id).append('\n');
            }
            final StringBuilder expectedFullFat = new StringBuilder("v\tid\n50\t1\n");
            for (int id = 2; id <= 201; id++) {
                expectedFullFat.append("null\t").append(id).append('\n');
            }

            final long savedLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String expectedStr = isFullFat ? expectedFullFat.toString() : expectedLight.toString();
                    // Measure exact tracker bytes held after Phase 1 + Phase 2 match (before Phase 3).
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024L * 1024L);
                    final long prePhase3Used;
                    try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                        assertPlanContains(factory, "impliedKey: true");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getInt(1));
                            prePhase3Used = sqlExecutionContext.getMemoryTracker().getUsed();
                            Assert.assertTrue("expected non-zero tracker usage after Phase 1", prePhase3Used > 0L);
                        }
                    }

                    // 1) +256B / +768B: headroom >>> 4 < 512B -> zero-alloc scalar path, 0 reclaims
                    // 2) +16384B: headroom >>> 4 = 1024B -> peak <= +1024B, 0B retained at EOF
                    // 3) +1048576B: capped at 8192B -> peak <= +8192B, 0B retained at EOF
                    final long[] extraBudgets = {256L, 768L, 16_384L, 1_048_576L};
                    for (long extra : extraBudgets) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, prePhase3Used + extra);
                        try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                            for (int run = 0; run < 2; run++) {
                                final AtomicInteger reclaimCalls = new AtomicInteger();
                                final MemoryTracker.Reclaimer reclaimer = reclaimCalls::incrementAndGet;
                                final StringSink sink = new StringSink();
                                long peakDuringPhase3 = 0L;
                                final long usedAtEnd;
                                final long usedAfterToTop;
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                                    tracker.addReclaimer(reclaimer);
                                    try {
                                        CursorPrinter.printHeader(factory.getMetadata(), sink);
                                        sink.put('\n');
                                        while (cursor.hasNext()) {
                                            final long usedNow = tracker.getUsed();
                                            if (usedNow > peakDuringPhase3) {
                                                peakDuringPhase3 = usedNow;
                                            }
                                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                                        }
                                        usedAtEnd = tracker.getUsed();
                                        cursor.toTop();
                                        usedAfterToTop = tracker.getUsed();
                                    } finally {
                                        tracker.removeReclaimer(reclaimer);
                                    }
                                }
                                Assert.assertEquals("expected zero reclaimer triggers (fullFat=" + isFullFat
                                        + ", extra=" + extra + ")", 0, reclaimCalls.get());
                                Assert.assertEquals("expected phase3Batch closed on Phase 3 exhaustion (fullFat="
                                        + isFullFat + ", extra=" + extra + ")", prePhase3Used, usedAtEnd);
                                Assert.assertEquals("expected phase3Batch closed after toTop() (fullFat="
                                        + isFullFat + ", extra=" + extra + ")", prePhase3Used, usedAfterToTop);
                                final long peakDelta = peakDuringPhase3 - prePhase3Used;
                                if (extra < 8_192L) {
                                    Assert.assertEquals("expected zero phase3Batch allocation under tight headroom",
                                            0L, peakDelta);
                                } else if (extra == 16_384L) {
                                    Assert.assertTrue("expected peak delta in (0, 1024], got " + peakDelta,
                                            peakDelta > 0L && peakDelta <= 1_024L);
                                } else {
                                    Assert.assertTrue("expected peak delta in (0, 8192], got " + peakDelta,
                                            peakDelta > 0L && peakDelta <= 8_192L);
                                }
                                TestUtils.assertEquals("mismatch for fullFat=" + isFullFat + ", extra=" + extra,
                                        expectedStr, sink.toString());
                            }
                        }
                    }
                }
                // Multi-batch headroom drop: once online 2x doubling reaches an 8KB batch (1_024 rows),
                // lowering the query limit mid-Phase-3 forces existingBytes > allowedBytes to close and
                // shrink phase3Batch on the next batch.
                executeWithoutQueryMemoryLimit("CREATE TABLE p3m_pq_m (k INT, v INT, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                executeWithoutQueryMemoryLimit("""
                        INSERT INTO p3m_pq_m
                        SELECT (1 + (x % 5))::INT, 10::INT, rpad(x::VARCHAR, 4_096, 'p'),
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 8) * 86_400_000_000L + ((x - 1) % 8) * 1_000L)
                        FROM long_sequence(64)
                        """);
                executeWithoutQueryMemoryLimit("ALTER TABLE p3m_pq_m CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                executeWithoutQueryMemoryLimit("CREATE TABLE p3m_b2500 (id INT, k INT, u INT)");
                executeWithoutQueryMemoryLimit("INSERT INTO p3m_b2500 SELECT x::INT, NULL::INT, 100::INT FROM long_sequence(2_500)");
                final String shrinkSql = "SELECT m.v, b.id FROM p3m_pq_m m FULL JOIN p3m_b2500 b ON m.v > b.u WHERE m.k = b.k";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024L * 1024L);
                    try (RecordCursorFactory factory = compile(shrinkSql, isFullFat)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            long rows = 0L;
                            long usedAtFullBatch = 0L;
                            long usedAfterShrink = 0L;
                            while (cursor.hasNext()) {
                                rows++;
                                if (rows == 1_025L) {
                                    // Batch 12 (after 1+1+2+4+8+16+32+64+128+256+512 = 1_024 rows) allocates
                                    // the full 8_192B phase3Batch. Tighten limit so allowedBytes = 1_536B
                                    // (< 8_192B and >= 512B), triggering the shrink branch on Batch 13.
                                    usedAtFullBatch = tracker.getUsed();
                                    Unsafe.putLongVolatile(
                                            tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET,
                                            usedAtFullBatch + 16_384L
                                    );
                                } else if (rows == 2_049L) {
                                    // Batch 13 shrunk phase3Batch from 8_192B to 1_024B (-7_168B).
                                    usedAfterShrink = tracker.getUsed();
                                }
                            }
                            Assert.assertEquals(2_500L, rows);
                            Assert.assertTrue("expected phase3Batch to shrink by >= 4_096B between Batch 12 ("
                                            + usedAtFullBatch + ") and Batch 13 (" + usedAfterShrink + ") (fullFat=" + isFullFat + ")",
                                    usedAfterShrink <= usedAtFullBatch - 4_096L);
                        }
                    }
                }

                // 4) Resource Group tracker (queryLimit == 0, tight groupLimit & processLimit) and
                //    signed negative headroom (used > limit while existingBytes == 8_192B):
                //    phase3Batch must respect group/process limits without triggering reclaimers,
                //    and negative headroom must close phase3Batch on Batch 13 rather than adding
                //    existingBytes onto clamped 0.
                final long groupBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                final long processBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                final MemoryTracker prevTracker = sqlExecutionContext.getMemoryTracker();
                final SqlExecutionCircuitBreaker prevBreaker = sqlExecutionContext.getCircuitBreaker();
                try {
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        final String expectedStr = isFullFat ? expectedFullFat.toString() : expectedLight.toString();
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);

                        // Measure pre-Phase-3 usage under a Resource Group tracker with queryLimit == 0.
                        Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
                        Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
                        final long rgPreUsed;
                        try (TestResourceMemoryTracker rg = new TestResourceMemoryTracker(groupBlock, processBlock);
                             RecordCursorFactory factory = compile(sql, isFullFat)) {
                            ((SqlExecutionContextImpl) sqlExecutionContext).setMemoryTracker(rg);
                            try (RecordCursor cursor = ((QueryProgress) factory).getBaseFactory().getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1, cursor.getRecord().getInt(1));
                                MemoryTracker.publishResourceMemoryCurrentThread();
                                rgPreUsed = rg.getUsed();
                            } finally {
                                ((SqlExecutionContextImpl) sqlExecutionContext).setMemoryTracker(prevTracker);
                            }
                        }

                        // A) Group limit leaves only +4_096B (queryLimit == 0): zero-alloc scalar path, 0 reclaims.
                        Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
                        Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
                        Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, rgPreUsed + 4_096L);
                        try (TestResourceMemoryTracker rg = new TestResourceMemoryTracker(groupBlock, processBlock);
                             RecordCursorFactory factory = compile(sql, isFullFat)) {
                            final AtomicInteger reclaimCalls = new AtomicInteger();
                            final MemoryTracker.Reclaimer reclaimer = reclaimCalls::incrementAndGet;
                            Assert.assertTrue(rg.addReclaimer(reclaimer));
                            ((SqlExecutionContextImpl) sqlExecutionContext).setMemoryTracker(rg);
                            final StringSink sink = new StringSink();
                            long peakUsed = 0L;
                            try (RecordCursor cursor = ((QueryProgress) factory).getBaseFactory().getCursor(sqlExecutionContext)) {
                                CursorPrinter.printHeader(factory.getMetadata(), sink);
                                sink.put('\n');
                                while (cursor.hasNext()) {
                                    MemoryTracker.publishResourceMemoryCurrentThread();
                                    peakUsed = Math.max(peakUsed, rg.getUsed());
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                                }
                            } finally {
                                rg.removeReclaimer(reclaimer);
                                ((SqlExecutionContextImpl) sqlExecutionContext).setMemoryTracker(prevTracker);
                            }
                            Assert.assertEquals("expected 0 reclaims under tight RG group limit (fullFat=" + isFullFat + ")",
                                    0, reclaimCalls.get());
                            Assert.assertEquals("expected 0B phase3Batch delta under tight RG group limit",
                                    0L, peakUsed - rgPreUsed);
                            TestUtils.assertEquals(expectedStr, sink.toString());
                        }

                        // B) Negative signed headroom (group used > group limit while existingBytes == 8_192B):
                        //    Math.max(0L, -7_800 + 8_192) >>> 4 = 24 < 512 closes phase3Batch (-8_192B),
                        //    whereas clamping rawAvailable to 0 before adding existingBytes gives 512 >= 512
                        //    and keeps the 8_192B allocation open.
                        final String rgNegSql = "SELECT a.v, b.id FROM p3m_a a FULL JOIN p3m_b2500 b ON a.v > b.u WHERE a.k = b.k";
                        Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
                        Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
                        Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 64L * 1024L * 1024L);
                        try (TestResourceMemoryTracker rg = new TestResourceMemoryTracker(groupBlock, processBlock);
                             RecordCursorFactory factory = compile(rgNegSql, isFullFat)) {
                            final AtomicInteger reclaimCalls = new AtomicInteger();
                            final MemoryTracker.Reclaimer reclaimer = reclaimCalls::incrementAndGet;
                            Assert.assertTrue(rg.addReclaimer(reclaimer));
                            ((SqlExecutionContextImpl) sqlExecutionContext).setMemoryTracker(rg);
                            long rows = 0L;
                            long usedWith8KBatch = 0L;
                            long usedAfterNegHeadroom = 0L;
                            try (RecordCursor cursor = ((QueryProgress) factory).getBaseFactory().getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    rows++;
                                    // p3m_a emits 1 unmatched NULL-key master row in Phase 2 before Phase 3 begins.
                                    if (rows == 1_026L) {
                                        MemoryTracker.publishResourceMemoryCurrentThread();
                                        usedWith8KBatch = rg.getUsed();
                                        Unsafe.putLongVolatile(
                                                groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET,
                                                Math.max(1L, usedWith8KBatch - 7_800L)
                                        );
                                    } else if (rows == 2_050L) {
                                        MemoryTracker.publishResourceMemoryCurrentThread();
                                        usedAfterNegHeadroom = rg.getUsed();
                                    }
                                }
                            } finally {
                                rg.removeReclaimer(reclaimer);
                                ((SqlExecutionContextImpl) sqlExecutionContext).setMemoryTracker(prevTracker);
                            }
                            Assert.assertEquals(2_501L, rows);
                            Assert.assertEquals("expected 0 reclaims on negative signed headroom (fullFat=" + isFullFat + ")",
                                    0, reclaimCalls.get());
                            Assert.assertTrue("expected negative signed headroom to close 8_192B phase3Batch (before="
                                            + usedWith8KBatch + ", after=" + usedAfterNegHeadroom + ", fullFat=" + isFullFat + ")",
                                    usedAfterNegHeadroom <= usedWith8KBatch - 8_192L);
                        }

                        // C) Deterministic OOM catch inside tryAddPhase3Candidate() at BOTH batchSize == 1
                        //    (Batch 3 initial 512B alloc -> phase3OomRowCap = 1L) and batchSize == 64
                        //    (Batch 9 512B -> 1_024B growth -> phase3OomRowCap = 64L), exercising Full-Fat
                        //    hasPendingPhase3RowId replay.
                        for (int targetBatchSize : new int[]{1, 64}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024L * 1024L);
                            try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                                final AtomicInteger batchChecks = new AtomicInteger();
                                final boolean[] isArmed = {false};
                                final boolean[] isTightened = {false};
                                // Online 2x doubling emits 1 Phase-2 row + 2 Phase-3 single-row batches
                                // before Batch 3 (rowCap=2, allocates at batchSize==1), and 1 + 128 = 129
                                // rows before Batch 9 (rowCap=128, grows 512B->1_024B at batchSize==64).
                                final int armAtEmitted = targetBatchSize == 1 ? 3 : 129;
                                final int triggerCheck = targetBatchSize == 1 ? 3 : 66;
                                final CountingSqlExecutionCircuitBreaker oomHook = new CountingSqlExecutionCircuitBreaker(prevBreaker) {
                                    @Override
                                    public void statefulThrowExceptionIfTripped() {
                                        super.statefulThrowExceptionIfTripped();
                                        if (isArmed[0] && !isTightened[0]) {
                                            if (batchChecks.incrementAndGet() == triggerCheck) {
                                                final MemoryTracker active = sqlExecutionContext.getMemoryTracker();
                                                if (active != null) {
                                                    Unsafe.putLongVolatile(
                                                            active.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET,
                                                            active.getUsed() + 64L
                                                    );
                                                    isTightened[0] = true;
                                                }
                                            }
                                        }
                                    }
                                };
                                ((SqlExecutionContextImpl) sqlExecutionContext).with(oomHook);
                                final StringSink sink = new StringSink();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    CursorPrinter.printHeader(factory.getMetadata(), sink);
                                    sink.put('\n');
                                    int emitted = 0;
                                    while (cursor.hasNext()) {
                                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                                        if (++emitted == armAtEmitted) {
                                            isArmed[0] = true;
                                        }
                                    }
                                } finally {
                                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                                }
                                Assert.assertTrue("expected OOM tightening to arm for targetBatchSize=" + targetBatchSize
                                        + " (fullFat=" + isFullFat + ")", isTightened[0]);
                                TestUtils.assertEquals("exact output after OOM fallback targetBatchSize=" + targetBatchSize
                                        + " (fullFat=" + isFullFat + ")", expectedStr, sink.toString());
                            }
                        }
                    }
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).setMemoryTracker(prevTracker);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                    Unsafe.free(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                    Unsafe.free(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
            }
        });
    }

    @Test
    public void testPhase3ParquetClampedLimitRejectedAndOversizedFrames() throws Exception {
        // Guards against O(M) Parquet cache thrashing across six edge cases:
        // 1) LIMIT-clamped Parquet slaves (trailing LIMIT K, leading LIMIT lo, hi, negative LIMIT -K)
        //    whose Phase 1 partial-window decode must not under-report retained frame bytes.
        // 2) joinKeyFilters rejecting the LIFO-first row of a cold over-budget Parquet frame must
        //    evict that frame and close the batch instead of tracking it in phase3BatchFrames.
        // 3) Oversized cold Parquet frames (F_over >= budget) on AsyncFiltered, single-row, multi-row,
        //    and exact-boundary slaves must evict cleanly on transition without redundant re-decodes.
        // 4) Interleaved sorted Parquet frames under a tight 2-frame budget must touch warm frames
        //    in LRU so active batch frames are not evicted mid-batch.
        // 5) Sparse (< 50% kept) row-filtered Parquet slaves (AsyncTopK, EncodedSort*) must report
        //    positive retainedBytes so Phase 3 chunks within budget.
        // 6) Warm cached frames exceeding remainingBudget must break the batch without cache thrash.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3e_m (k INT, v INT)");
            execute("INSERT INTO p3e_m SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(100)");

            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            final int savedRowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
            try {
                // 1) Clamped LIMIT Parquet slave: 3 partitions x 1_000 rows (~40KB each), 64KB budget.
                //    Trailing LIMIT 2_005 decodes only 5 rows (~200B) of Day 3 during Phase 1; Phase 3
                //    decodes the full Day 3 row group (~40KB) and must not co-batch it with Day 2 (~40KB).
                execute("CREATE TABLE p3e_lim (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_lim
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 1_000) * 86_400_000_000L + ((x - 1) % 1_000) * 1_000L)
                        FROM long_sequence(3_000)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_lim CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);

                final String[][] clampedSqls = {
                        {
                                "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                                        + "FROM p3e_m m FULL JOIN (SELECT * FROM p3e_lim LIMIT 2_005) b ON m.v > b.u WHERE m.k = b.k",
                                "2005"
                        },
                        {
                                "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                                        + "FROM p3e_m m FULL JOIN (SELECT * FROM p3e_lim LIMIT 995, 2_005) b ON m.v > b.u WHERE m.k = b.k",
                                "1010"
                        },
                        {
                                "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                                        + "FROM p3e_m m FULL JOIN (SELECT * FROM p3e_lim LIMIT -1_005) b ON m.v > b.u WHERE m.k = b.k",
                                "1005"
                        },
                };
                for (String[] pair : clampedSqls) {
                    assertQuery(pair[0])
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("count\tcount1\tcount2\tcount3\n0\t" + pair[1] + "\t" + pair[1] + "\t" + pair[1] + "\n");
                    try (RecordCursorFactory factory = compile(pair[0], false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals(2, pools.size());
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(Long.parseLong(pair[1]), cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            final long evictions = slavePool.getBindGeneration() - genBefore;
                            Assert.assertTrue("expected O(1) evictions (<= 15) for clamped LIMIT slave, got " + evictions
                                    + " for " + pair[0], evictions <= 15L);
                        }
                    }
                }

                // 2) joinKeyFilters rejecting LIFO-first row of cold over-budget / oversized frames:
                //    3-way JOIN with p3e_c attaches joinKeyFilters (b.keep = c.keep) directly to the
                //    implied-key FULL JOIN without pushing b.keep down into the slave scan.
                //    - Day 3 (300 rows, ~12KB) enters batch first; Day 2 (1_500 rows, ~60KB) is sized
                //      via getKnownFrameDecodedBytes() and separated before decoding.
                //    - Day 4 (3_000 rows, ~120KB oversized, LIFO-first row has keep=0) is rejected on
                //      an empty batch (batchSize == 0, rejectedBytes >= budget) and tracked as oversized.
                execute("CREATE TABLE p3e_c (k INT, keep INT)");
                execute("INSERT INTO p3e_c VALUES (NULL, 1), (1, 1)");
                execute("CREATE TABLE p3e_rej (k INT, u INT, keep INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_rej
                        SELECT NULL::INT, 100::INT,
                               CASE WHEN x = 1_500 THEN 0 ELSE 1 END,
                               x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_500)
                        """);
                execute("""
                        INSERT INTO p3e_rej
                        SELECT NULL::INT, 100::INT,
                               CASE WHEN x = 1_500 THEN 0 ELSE 1 END,
                               x, x * 2, x * 3, x * 4,
                               ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_500)
                        """);
                execute("""
                        INSERT INTO p3e_rej
                        SELECT NULL::INT, 100::INT, 1,
                               x, x * 2, x * 3, x * 4,
                               ('2025-01-03T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(300)
                        """);
                execute("""
                        INSERT INTO p3e_rej
                        SELECT NULL::INT, 100::INT,
                               CASE WHEN x = 3_000 THEN 0 ELSE 1 END,
                               x, x * 2, x * 3, x * 4,
                               ('2025-01-04T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(3_000)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_rej CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();

                final String rejSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3e_m m FULL JOIN p3e_rej b ON m.v > b.u "
                        + "JOIN p3e_c c ON m.k = c.k AND b.k = c.k AND b.keep = c.keep";
                assertQuery(rejSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                0\t6297\t6297\t6297
                                """);
                try (RecordCursorFactory factory = compile(rejSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertTrue(pools.size() >= 2);
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(6_297L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected O(1) evictions (<= 20) on joinKeyFilters rejected frame, got " + evictions,
                                evictions <= 20L);
                    }
                }

                // 3) Oversized cold Parquet frame (F_over >= 64KB) followed by small frames (~12KB each)
                //    in natural order (AsyncFiltered slave) and descending order (visits Day 1 first):
                //    phase3OversizedBatchFrame evicts Day 1 on transition so Days 2..4 co-batch cleanly
                //    with cachedBytes < 64KB instead of reusing Day 1's ~120KB buffer shell.
                execute("CREATE TABLE p3e_over (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // Day 1: 3_000 rows (~120KB > 64KB budget, single RG)
                execute("""
                        INSERT INTO p3e_over
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(3_000)
                        """);
                // Days 2..4: 300 rows each (~12KB each; all 3 fit together inside 64KB once Day 1 is evicted)
                execute("""
                        INSERT INTO p3e_over
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000L)
                        FROM long_sequence(900)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_over CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();

                for (String overSql : new String[]{
                        "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() FROM p3e_m m FULL JOIN (SELECT * FROM p3e_over WHERE u > 0) b ON m.v > b.u WHERE m.k = b.k",
                        "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() FROM p3e_m m FULL JOIN (SELECT k, u, p1, p2, p3, p4 FROM p3e_over ORDER BY ts DESC) b ON m.v > b.u WHERE m.k = b.k",
                }) {
                    assertQuery(overSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2\tcount3
                                    0\t3900\t3900\t3900
                                    """);
                    try (RecordCursorFactory factory = compile(overSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals(2, pools.size());
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3_900L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            final long evictions = slavePool.getBindGeneration() - genBefore;
                            Assert.assertTrue("expected O(1) evictions (<= 15) on oversized-frame transition, got "
                                    + evictions + " for " + overSql, evictions <= 15L);
                            if (overSql.contains("ORDER BY ts DESC")) {
                                // Evicting phase3OversizedBatchFrame AFTER batch-break avoids an extra
                                // eviction + re-decode of Day 1 right before resolving Day 1's final batch.
                                Assert.assertTrue("expected <= 9 bindGen bumps without premature oversized eviction, got " + evictions,
                                        evictions <= 9L);
                                // Without phase3OversizedBatchFrame eviction, Days 2..3 reuse Day 1's ~132KB
                                // shell in-place, leaving cachedBytes >= 120_000B and cachedFrameCount == 1
                                // (Day 4 is the active WAL partition and remains native).
                                Assert.assertTrue("expected Days 2..3 to co-batch below 64KB after Day 1 eviction, got cachedBytes="
                                                + slavePool.getCachedBytes() + ", frames=" + slavePool.getCachedFrameCount(),
                                        slavePool.getCachedBytes() < 64L * 1024L && slavePool.getCachedFrameCount() >= 2);
                            }
                        }
                    }
                }
                // Oversized frame filling an exact rowCap (4_096 rows) before 3 small frames:
                // trackUnmeasuredOversizedPhase3Frame() must still record it so Days 2..4 co-batch cleanly.
                execute("CREATE TABLE p3e_over4096 (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_over4096
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(4_096)
                        """);
                execute("""
                        INSERT INTO p3e_over4096
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000L)
                        FROM long_sequence(900)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_over4096 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                final String over4096Sql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3e_m m FULL JOIN (SELECT k, u, p1, p2, p3, p4 FROM p3e_over4096 ORDER BY ts DESC) b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(over4096Sql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_996L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("expected Days 2..3 to co-batch below 64KB after 4_096-row oversized frame, got cachedBytes="
                                        + slavePool.getCachedBytes() + ", frames=" + slavePool.getCachedFrameCount(),
                                slavePool.getCachedBytes() < 64L * 1024L && slavePool.getCachedFrameCount() >= 2);
                    }
                }
                // Exact-budget joinKeyFilters rejection after native rows: native Day 5 followed by
                // Parquet Day 4 (2_048 rows x 32B = 65_536B == budget, all keep=0) followed by small
                // Parquet Days 1..3 (300 rows each). Day 4 must be tracked as oversized and evicted
                // before Day 3 decodes so Days 1..3 co-batch cleanly below 64KB.
                execute("CREATE TABLE p3e_exact_rej (k INT, u INT, keep INT, p1 LONG, p2 LONG, p3 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO p3e_exact_rej
                        SELECT NULL::INT, 100::INT, 1, x, x * 2, x * 3,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000L)
                        FROM long_sequence(900)
                        """);
                execute("""
                        INSERT INTO p3e_exact_rej
                        SELECT NULL::INT, 100::INT, 0, x, x * 2, x * 3,
                               ('2025-01-04T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(2_048)
                        """);
                execute("""
                        INSERT INTO p3e_exact_rej
                        SELECT NULL::INT, 100::INT, 1, x, x * 2, x * 3,
                               ('2025-01-05T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(20)
                        """);
                execute("ALTER TABLE p3e_exact_rej CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-05'");
                final String exactRejSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3), count() "
                        + "FROM p3e_m m FULL JOIN p3e_exact_rej b ON m.v > b.u "
                        + "JOIN p3e_c c ON m.k = c.k AND b.k = c.k AND b.keep = c.keep";
                try (RecordCursorFactory factory = compile(exactRejSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertTrue(pools.size() >= 2);
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(920L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long bindGenDelta = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected Days 1..3 to co-batch below 64KB without extra eviction after exact-budget rejection, got cachedBytes="
                                        + slavePool.getCachedBytes() + ", frames=" + slavePool.getCachedFrameCount() + ", bindGenDelta=" + bindGenDelta,
                                slavePool.getCachedBytes() < 64L * 1024L && slavePool.getCachedFrameCount() >= 3 && bindGenDelta <= 9L);
                    }
                }
                // Single-row oversized frame (1 NULL-key row in oversized Day 1 followed by small
                // Days 2..3): exercises trackUnmeasuredOversizedPhase3Frame() solely on the
                // resolvePhase3SingleRow() path (never resolvePhase3Batch() on Day 1).
                execute("CREATE TABLE p3e_over1 (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_over1
                        SELECT CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(2_000)
                        """);
                execute("""
                        INSERT INTO p3e_over1
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000L)
                        FROM long_sequence(900)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_over1 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                final String over1Sql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3e_m m FULL JOIN (SELECT k, u, p1, p2, p3, p4 FROM p3e_over1 ORDER BY ts DESC) b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(over1Sql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(901L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("expected Days 2..3 to co-batch below 64KB after 1-row oversized frame, got cachedBytes="
                                        + slavePool.getCachedBytes() + ", frames=" + slavePool.getCachedFrameCount(),
                                slavePool.getCachedBytes() < 64L * 1024L && slavePool.getCachedFrameCount() >= 2);
                    }
                }

                // Multi-row unmeasured oversized frame after prior small rows (Day 1 has 4 small
                // NULL rows raising rowCap to 4; oversized Day 2 has exactly 4 NULL rows so Batch 4
                // fills rowCap=4 inside Day 2 and exercises trackUnmeasuredOversizedPhase3Frame()
                // solely on the resolvePhase3Batch() path, never resolvePhase3SingleRow()).
                execute("CREATE TABLE p3e_over_mid (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_over_mid
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(4)
                        """);
                execute("""
                        INSERT INTO p3e_over_mid
                        SELECT CASE WHEN x <= 4 THEN NULL::INT ELSE 99::INT END, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(2_000)
                        """);
                execute("""
                        INSERT INTO p3e_over_mid
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-03T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000L)
                        FROM long_sequence(900)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_over_mid CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                final String overMidSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3e_m m FULL JOIN (SELECT k, u, p1, p2, p3, p4 FROM p3e_over_mid ORDER BY ts DESC) b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(overMidSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(908L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("expected Days 3..5 to co-batch (3 frames) below 64KB after mid-query 4-row oversized frame, got cachedBytes="
                                        + slavePool.getCachedBytes() + ", frames=" + slavePool.getCachedFrameCount(),
                                slavePool.getCachedBytes() < 64L * 1024L && slavePool.getCachedFrameCount() >= 3);
                    }
                }

                // Single-row batch (LIMIT 2) on oversized Day 1 returns exact first 2 rows.
                assertQuery("SELECT m.v, b.u, b.p1 + b.p2 + b.p3 + b.p4 s FROM p3e_m m FULL JOIN (SELECT k, u, p1, p2, p3, p4 FROM p3e_over ORDER BY ts DESC) b ON m.v > b.u WHERE m.k = b.k LIMIT 2")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tu\ts
                                null\t100\t10
                                null\t100\t20
                                """);

                // 4) Interleaved sorted Parquet slave under a 2-frame budget: touching warm frames keeps
                //    active batch frames at the MRU end instead of evicting them mid-batch.
                execute("CREATE TABLE p3e_lru (k INT, u INT, ord INT, p1 LONG, p2 LONG, p3 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_lru
                        SELECT NULL::INT, 100::INT,
                               CASE WHEN ((x - 1) / 300) IN (0, 1) THEN ((x - 1) % 300)::INT
                                    ELSE (1_000 + ((x - 1) % 300))::INT END,
                               x, x * 2, x * 3,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000L)
                        FROM long_sequence(1_200)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_lru CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 36L * 1024L);
                final String lruSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3), count() "
                        + "FROM p3e_m m FULL JOIN (SELECT k, u, ord, p1, p2, p3 FROM p3e_lru ORDER BY ord) b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(lruSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1_200L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected <= 20 evictions on 2-frame interleaved sorted slave, got " + evictions,
                                evictions <= 20L);
                    }
                }

                // 5) Sparse (< 50% kept per row group) row-filtered Parquet slaves via AsyncTopK,
                //    EncodedSortLimitedLight, and EncodedSortLight: getFrameRetainedBytes() must
                //    report positive retainedBytes for isRowFiltered buffers so Phase 3 chunks
                //    frames within the 128KB budget instead of packing all 15 frames and thrashing O(M*F).
                execute("CREATE TABLE p3e_rf (k INT, u INT, ord INT, flag INT, p1 LONG, p2 LONG, p3 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_rf
                        SELECT NULL::INT, 100::INT,
                               CASE WHEN ((x - 1) % 1_000) < 10 THEN ((x - 1) % 1_000)::INT
                                    ELSE (1_000 + ((x - 1) % 1_000))::INT END,
                               CASE WHEN ((x - 1) % 1_000) < 10 THEN 1 ELSE 0 END,
                               x, x * 2, x * 3,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 1_000) * 86_400_000_000L + ((x - 1) % 1_000) * 1_000L)
                        FROM long_sequence(15_000)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3e_rf CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 128L * 1024L);
                final String[] rowFilteredSqls = {
                        // AsyncTopK (ORDER BY ord LIMIT 150 -> 10/1_000 = 1% kept per RG, interleaved across 15 RGs)
                        "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3), count() "
                                + "FROM p3e_m m FULL JOIN (SELECT k, u, ord, p1, p2, p3 FROM p3e_rf ORDER BY ord LIMIT 150) b ON m.v > b.u WHERE m.k = b.k",
                        // EncodedSortLimitedLight (LIMIT offset, hi)
                        "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3), count() "
                                + "FROM p3e_m m FULL JOIN (SELECT k, u, ord, p1, p2, p3 FROM p3e_rf ORDER BY ord LIMIT 1, 150) b ON m.v > b.u WHERE m.k = b.k",
                        // EncodedSortLight (selective WHERE < 50% + ORDER BY ord)
                        "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3), count() "
                                + "FROM p3e_m m FULL JOIN (SELECT k, u, ord, p1, p2, p3 FROM p3e_rf WHERE flag = 1 ORDER BY ord) b ON m.v > b.u WHERE m.k = b.k",
                };
                final long[] expectedRfCounts = {150L, 149L, 150L};
                for (int i = 0; i < rowFilteredSqls.length; i++) {
                    final String rfSql = rowFilteredSqls[i];
                    try (RecordCursorFactory factory = compile(rfSql, false)) {
                        assertPlanContains(factory, "Hash Full Outer Join Light");
                        assertPlanContains(factory, "impliedKey: true");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals(2, pools.size());
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(expectedRfCounts[i], cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            final long evictions = slavePool.getBindGeneration() - genBefore;
                            // Without getFrameRetainedBytes() reporting isRowFiltered frames, M=100 thrashes > 10_000 evictions.
                            Assert.assertTrue("expected bounded evictions (< 400 vs > 10_000 thrash) on row-filtered slave, got "
                                    + evictions + " for " + rfSql, evictions < 400L);
                        }
                    }
                }

                // 6) Warm cached frame exceeding remainingBudget: 3 ~44KB Parquet partitions under
                //    64KB budget where Phase 1 leaves Day 3 warm and Phase 2 probes a matched key
                //    in Day 2, so both Day 3 and Day 2 stay warm at Phase 3 entry. When Phase 3 LIFO
                //    crosses from Day 3 to warm Day 2, frameBytes (44KB) > remainingBudget (~21KB)
                //    parks Day 2 and breaks without thrashing.
                execute("CREATE TABLE p3e_warm_m (k INT, v INT)");
                execute("INSERT INTO p3e_warm_m SELECT CASE WHEN x = 1 THEN 1::INT ELSE (10 + (x % 5))::INT END, 10::INT FROM long_sequence(50)");
                execute("CREATE TABLE p3e_warm_b (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO p3e_warm_b
                        SELECT CASE WHEN x <= 5 THEN NULL::INT ELSE 99::INT END, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_100)
                        """);
                execute("""
                        INSERT INTO p3e_warm_b
                        SELECT CASE WHEN x = 1 THEN 1::INT WHEN x <= 6 THEN NULL::INT ELSE 99::INT END,
                               CASE WHEN x = 1 THEN 5::INT ELSE 100::INT END, x, x * 2, x * 3, x * 4,
                               ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_100)
                        """);
                execute("""
                        INSERT INTO p3e_warm_b
                        SELECT CASE WHEN x <= 5 THEN NULL::INT ELSE 99::INT END, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-03T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_100)
                        """);
                // Dummy Day 4 active partition (no NULL keys) so Days 1..3 all convert to Parquet.
                execute("INSERT INTO p3e_warm_b VALUES (99, 100, 1, 2, 3, 4, '2025-01-04T00:00:00.000000Z')");
                execute("ALTER TABLE p3e_warm_b CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                // Phase 1 interval-prunes Day 4 and scans Parquet Days 1..3 (leaving Day 3 pinned by
                // FRAME_MEMORY); Phase 2 probes matched key k=1 in Day 2 via RECORD_B, leaving both
                // Day 3 and Day 2 warm across unbindAll() so Batch 4 crosses from Day 3 to warm Day 2.
                final String warmSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3e_warm_m m FULL JOIN (SELECT * FROM p3e_warm_b WHERE ts < '2025-01-04') b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(warmSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                1\t16\t16\t16
                                """);
                try (RecordCursorFactory factory = compile(warmSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(16L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected <= 8 evictions on warm-frame budget break, got " + evictions,
                                evictions <= 8L);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, savedRowGroupSize);
            }
        });
    }

    @Test
    public void testPhase3ParquetHeterogeneousFramesAvoidSpeculativeDoubleDecode() throws Exception {
        // Guards against speculative cold-frame probing evicting warm batch frames and double-decoding
        // heterogeneous Parquet row groups (alternating small/large partitions, equal-row-count VARCHAR
        // length heterogeneity, trailing partial row-group splits on direct and AsyncFiltered scans,
        // and 3-table joinKeyFilters rejection).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3h_m (k INT, v INT)");
            execute("INSERT INTO p3h_m SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(10)");

            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            final int savedRowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            try {
                // 1) Alternating small (240 rows, ~9.6KB) and large (1_440 rows, ~57.6KB) partitions
                //    under 64KB budget (20 partitions): getKnownFrameDecodedBytes() knows each cold
                //    frame's Phase 1 size and breaks before decoding instead of evicting + double-decoding.
                execute("CREATE TABLE p3h_alt (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                for (int d = 0; d < 20; d++) {
                    final int rows = (d & 1) == 0 ? 1_440 : 240;
                    execute("INSERT INTO p3h_alt "
                            + "SELECT CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, 100::INT, x, x * 2, x * 3, x * 4, "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(" + rows + ")");
                }
                execute("ALTER TABLE p3h_alt CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                for (String joinKw : new String[]{"FULL JOIN", "RIGHT JOIN"}) {
                    final String sql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                            + "FROM p3h_m m " + joinKw + " p3h_alt b ON m.v > b.u WHERE m.k = b.k";
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2\tcount3
                                    0\t20\t20\t20
                                    """);
                    try (RecordCursorFactory factory = compile(sql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals(2, pools.size());
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            final long bindGenDelta = slavePool.getBindGeneration() - genBefore;
                            // 20 frames: Phase 1 (~19) + Phase 3 (~19) = ~38 bindGen bumps;
                            // speculative double-decode would push bindGenDelta past 54.
                            Assert.assertTrue("expected no speculative double-decode (bindGenDelta <= 42), got "
                                    + bindGenDelta + " for " + joinKw, bindGenDelta <= 42L);
                        }
                    }
                }

                // 2) Equal-row-count (200 rows/partition) alternating VARCHAR lengths (24B vs 270B):
                //    row counts are identical, so only getKnownFrameDecodedBytes() avoids double-decode.
                execute("CREATE TABLE p3h_vch (k INT, u INT, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                final String shortPad = "a".repeat(24);
                final String longPad = "b".repeat(270);
                for (int d = 0; d < 20; d++) {
                    final String pad = (d & 1) == 0 ? longPad : shortPad;
                    execute("INSERT INTO p3h_vch "
                            + "SELECT CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, 100::INT, '" + pad + "', "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(200)");
                }
                execute("ALTER TABLE p3h_vch CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                final String vchSql = "SELECT count(m.v), count(b.u), sum(length(b.pad)), count() "
                        + "FROM p3h_m m FULL JOIN p3h_vch b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(vchSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tsum\tcount2
                                0\t20\t2940\t20
                                """);
                try (RecordCursorFactory factory = compile(vchSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(20L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long bindGenDelta = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected no speculative double-decode on VARCHAR heterogeneity (<= 42), got "
                                + bindGenDelta, bindGenDelta <= 42L);
                    }
                }
                // AsyncFiltered over equal-row-count heterogeneous VARCHAR:
                // 2a) Full-frame Phase 1 worker decodes (u > 0) propagate exact decoded bytes into the
                //     consumer pool, eliminating speculative double-decode completely (<= 22 bindGen bumps).
                final String asyncVchSql = "SELECT count(m.v), count(b.u), sum(length(b.pad)), count() "
                        + "FROM (SELECT * FROM p3h_m WHERE test_latched_counter()) m "
                        + "FULL JOIN (SELECT * FROM p3h_vch WHERE u > 0) b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(asyncVchSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tsum\tcount2
                                0\t20\t2940\t20
                                """);
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(asyncVchSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals(2, pools.size());
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            final long bindGenDelta = slavePool.getBindGeneration() - genBefore;
                            Assert.assertTrue("expected AsyncFiltered Phase 1 to record known decoded bytes on frame 0",
                                    slavePool.getKnownFrameDecodedBytes(0) > 0L);
                            Assert.assertTrue("expected exact 1.0x Phase-3 decodes on AsyncFiltered heterogeneous VARCHAR (<= 22 vs 37 thrash), got "
                                    + bindGenDelta, bindGenDelta <= 22L);
                        }
                    }
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                // Under 80KB budget, adjacent long (~58KB) + short (~8KB) frames fit together:
                // AsyncFiltered Phase 1 propagating exact known bytes co-batches pairs into <= 160
                // master evals (vs 210 single-frame evals if knownBytes stays -1L).
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 80L * 1024L);
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(asyncVchSql, false);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(20L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int asyncVchMasterEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected AsyncFiltered known-bytes propagation to co-batch frames under 80KB (<= 160 master evals vs 210 single-frame), got "
                            + asyncVchMasterEvals, asyncVchMasterEvals <= 160);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                    setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                }

                // 2b) Selective late-materialized AsyncFiltered (1% selectivity -> worker decodes subset
                //     of rows, so getFullWindowDecodedBytes() returns -1L) with periodic runs of 5 small
                //     partitions followed by a large partition (3 cycles = 18 partitions): Phase 3 never
                //     speculatively decodes an unmeasured cold frame onto a non-empty batch, achieving
                //     exact 1.0x decodes with zero double-decode thrashing.
                execute("CREATE TABLE p3h_vch_lm (k INT, u INT, flag INT, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 18; d++) {
                    final String pad = (d % 6) == 0 ? longPad : shortPad;
                    execute("INSERT INTO p3h_vch_lm "
                            + "SELECT CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, 100::INT, "
                            + "CASE WHEN x <= 2 THEN 1 ELSE 0 END, '" + pad + "', "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(200)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3h_vch_lm CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                final String lateMatVchSql = "SELECT count(m.v), count(b.u), sum(length(b.pad)), count() "
                        + "FROM p3h_m m FULL JOIN (SELECT * FROM p3h_vch_lm WHERE flag = 1) b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(lateMatVchSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(18L, cursor.getRecord().getLong(3));
                        Assert.assertEquals(3L * 270L + 15L * 24L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                        final long bindGenDelta = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected exact 1.0x Phase-3 decodes on periodic late-mat AsyncFiltered (<= 19 vs 30+ thrash), got "
                                + bindGenDelta, bindGenDelta <= 19L);
                    }
                }

                // 2c) Reused compiled AsyncFiltered factory across bind-variable bands (Small -> Large
                //     and Large -> Small): clearing lastDecodedFrameBytes via IntLongHashMap.clear()
                //     prevents stale pre-reset frame byte counts from resurrecting on Exec 2.
                execute("CREATE TABLE p3h_reuse (k INT, u INT, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 12; d++) {
                    final String pad = d < 6 ? shortPad : longPad;
                    execute("INSERT INTO p3h_reuse "
                            + "SELECT CASE WHEN x = 1 THEN NULL::INT ELSE 99::INT END, 100::INT, '" + pad + "', "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(200)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3h_reuse CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                final String reuseSql = "SELECT count(m.v), count(b.u), sum(length(b.pad)), count() "
                        + "FROM p3h_m m FULL JOIN (SELECT * FROM p3h_reuse WHERE ts >= $1 AND ts < $2 AND u > 0) b "
                        + "ON m.v > b.u WHERE m.k = b.k";
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2025-01-01T00:00:00.000000Z"));
                bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2025-01-07T00:00:00.000000Z"));
                try (RecordCursorFactory factory = compile(reuseSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(6L, cursor.getRecord().getLong(3));
                        Assert.assertEquals(144L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    // Exec 2 switches to large band (Days 6..11, ~58KB each under 64KB cache):
                    // stale ~10KB entries from Exec 1 would trigger 2x-3x decodes (> 10 bindGen bumps).
                    bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2025-01-07T00:00:00.000000Z"));
                    bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2025-01-13T00:00:00.000000Z"));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(6L, cursor.getRecord().getLong(3));
                        Assert.assertEquals(1_620L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                        final long bindGenDelta = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected no stale-size thrash on reused AsyncFiltered factory (<= 8 vs 15+ stale), got "
                                + bindGenDelta, bindGenDelta <= 8L);
                    }
                } finally {
                    bindVariableService.clear();
                }

                execute("CREATE TABLE p3h_c (k INT, tag INT)");
                execute("INSERT INTO p3h_c VALUES (1, 1), (NULL, 1)");
                execute("CREATE TABLE p3h_vch_jkf (k INT, u INT, tag INT, flag INT, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 6; d++) {
                    final String pad = (d & 1) == 0 ? longPad : shortPad;
                    final int tag = (d & 1) == 0 ? 0 : 1;
                    final int nullRows = d == 5 ? 3 : 1;
                    execute("INSERT INTO p3h_vch_jkf "
                            + "SELECT CASE WHEN x <= " + nullRows + " THEN NULL::INT ELSE 99::INT END, 100::INT, " + tag + ", "
                            + "CASE WHEN x <= 3 THEN 1 ELSE 0 END, '" + pad + "', "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(200)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3h_vch_jkf CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                final String asyncJkfSql = "SELECT count(m.v), count(b.u), sum(length(b.pad)), count() "
                        + "FROM p3h_m m FULL JOIN (SELECT * FROM p3h_vch_jkf WHERE flag = 1) b ON m.v > b.u "
                        + "JOIN p3h_c c ON m.k = c.k AND b.k = c.k AND b.tag = c.tag";
                assertQuery(asyncJkfSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tsum\tcount2
                                0\t5\t120\t5
                                """);

                // 3) Trailing partial row-group split (1_150 rows/partition with rowGroupSize=1_000 ->
                //    RG0=1_000 rows ~40KB + RG1=150 rows ~6KB under 44KB budget, 6 partitions = 12 RGs).
                //    Verify both direct scan (exact getKnownFrameDecodedBytes) and AsyncFiltered scan
                //    (unmeasured cold-frame single-frame break) avoid double-decoding.
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
                execute("CREATE TABLE p3h_split (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                for (int d = 0; d < 6; d++) {
                    execute("INSERT INTO p3h_split "
                            + "SELECT CASE WHEN x IN (1, 1_001) THEN NULL::INT ELSE 99::INT END, 100::INT, x, x * 2, x * 3, x * 4, "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(1_150)");
                }
                execute("ALTER TABLE p3h_split CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 44L * 1024L);
                for (String splitSql : new String[]{
                        "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() FROM p3h_m m FULL JOIN p3h_split b ON m.v > b.u WHERE m.k = b.k",
                        "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() FROM p3h_m m FULL JOIN (SELECT * FROM p3h_split WHERE u > 0) b ON m.v > b.u WHERE m.k = b.k",
                }) {
                    assertQuery(splitSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2\tcount3
                                    0\t12\t12\t12
                                    """);
                    try (RecordCursorFactory factory = compile(splitSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals(2, pools.size());
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(12L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            final long bindGenDelta = slavePool.getBindGeneration() - genBefore;
                            // Direct scan: ~22 (11 P1 + 11 P3); AsyncFiltered: ~12 (0 P1 on consumer pool + 12 P3).
                            // Speculative double-decode would push direct to >= 32 and AsyncFiltered to >= 22.
                            final long maxAllowed = splitSql.contains("WHERE u > 0") ? 15L : 25L;
                            Assert.assertTrue("expected no trailing-RG double-decode (bindGenDelta <= " + maxAllowed
                                    + "), got " + bindGenDelta + " for " + splitSql, bindGenDelta <= maxAllowed);
                        }
                    }
                }

                // 4) Unrelated SCATTERED Parquet queries (ORDER BY, HashJoinLight, AsyncTopK) must NOT
                //    opt into known-decoded-bytes recording (zero IntLongHashMap allocation, zero sumChunkBytes).
                final boolean savedParallelHashJoin = sqlExecutionContext.isParallelHashJoinEnabled();
                sqlExecutionContext.setParallelHashJoinEnabled(false);
                try {
                    for (String unrelatedSql : new String[]{
                            "SELECT * FROM p3h_vch WHERE u > 0 ORDER BY u",
                            "SELECT m.v, b.u FROM p3h_m m JOIN (SELECT * FROM p3h_vch WHERE u > 0) b ON m.k = b.k",
                            "SELECT * FROM p3h_vch WHERE u > 0 ORDER BY u LIMIT 5",
                    }) {
                        try (RecordCursorFactory factory = compile(unrelatedSql, false);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertTrue("expected at least 1 pool for " + unrelatedSql, pools.size() >= 1);
                            while (cursor.hasNext()) {
                                // drain
                            }
                            for (int i = 0, n = pools.size(); i < n; i++) {
                                final PageFrameMemoryPool pool = pools.getQuick(i);
                                Assert.assertFalse("unrelated SCATTERED query must not record known decoded bytes: " + unrelatedSql,
                                        pool.isRecordingKnownDecodedBytes());
                                Assert.assertEquals(-1L, pool.getKnownFrameDecodedBytes(0));
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setParallelHashJoinEnabled(savedParallelHashJoin);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, savedRowGroupSize);
            }
        });
    }

    @Test
    public void testPhase3ParquetSlaveBoundedCacheAndWrapperPools() throws Exception {
        // Verifies that Light-mode Phase 3 chunks Parquet slaves by both distinct frame cap
        // (maxCachedBuffers) and decoded byte budget (effectiveBudgetBytes), skips native frames
        // in mixed native/Parquet tables, deduplicates repeated frames on sorted slaves, and
        // discovers PageFrameMemoryPools through filter, limit, negative-limit, virtual-function,
        // and encoded-sort slave wrappers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3s_m (k INT, v INT)");
            execute("INSERT INTO p3s_m SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(20)");

            // Part A: >256-frame (300-frame) Parquet slave with 300 unmatched NULL rows (1 per frame).
            execute("CREATE TABLE p3s_pq300 (k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("""
                    INSERT INTO p3s_pq300
                    SELECT NULL::INT, 100::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 3_600_000_000L)
                    FROM long_sequence(300)
                    """);
            execute("ALTER TABLE p3s_pq300 CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final String pq300Sql = "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN p3s_pq300 b ON m.v > b.u WHERE m.k = b.k";
            assertQuery(pq300Sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            count\tcount1\tcount2
                            0\t300\t300
                            """);
            try (RecordCursorFactory factory = compile(pq300Sql, false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    Assert.assertEquals(2, pools.size());
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    final long genBefore = slavePool.getBindGeneration();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(300L, cursor.getRecord().getLong(2));
                    Assert.assertFalse(cursor.hasNext());
                    final long evictions = slavePool.getBindGeneration() - genBefore;
                    // Without frame chunking, 20 master rows x 300 frames causes ~6_000 evictions.
                    Assert.assertTrue("expected < 1_000 slave evictions with 256-frame chunking, got " + evictions,
                            evictions < 1_000L);
                }
            }

            // Part A2: 1_024 small Parquet row groups in one partition (1 NULL row per 10-row RG)
            // so online 2x doubling reaches cap=512 with >256 remaining distinct frames and actively
            // triggers batchDistinctFrames >= phase3SlaveFrameLimit (256) well within the 256MB byte budget.
            final int savedRgSize = configuration.getPartitionEncoderParquetRowGroupSize();
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
            try {
                execute("CREATE TABLE p3s_pq1024 (k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3s_pq1024
                        SELECT CASE WHEN (x % 10) = 1 THEN NULL::INT ELSE 999::INT END, 100::INT,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(10_240)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3s_pq1024 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, savedRgSize);
            }
            final String pq1024Sql = "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN p3s_pq1024 b ON m.v > b.u WHERE m.k = b.k";
            try (RecordCursorFactory factory = compile(pq1024Sql, false)) {
                assertPlanContains(factory, "Hash Full Outer Join Light");
                assertPlanContains(factory, "impliedKey: true");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    Assert.assertEquals(2, pools.size());
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    final long genBefore = slavePool.getBindGeneration();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_024L, cursor.getRecord().getLong(2));
                    Assert.assertFalse(cursor.hasNext());
                    final long evictions = slavePool.getBindGeneration() - genBefore;
                    // With 256-frame cap, ~1_500-2_100 bindGen bumps (Phase 1 + Phase 3); without it,
                    // packing >256 frames into a 256-slot cache thrashes >10_000 evictions across M=20.
                    Assert.assertTrue("expected Parquet decodes (> 1_000) and bounded evictions (< 3_000) on 1_024-RG table, got " + evictions,
                            evictions > 1_000L && evictions < 3_000L);
                }
            }

            // Indexed-symbol slave spanning 150 daily partitions verifies exact results across many frames
            // and confirms FilterOnValues exposes its underlying PageFrameMemoryPool (native, unbounded).
            execute("CREATE TABLE p3s_idx (k INT, u INT, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3s_idx
                    SELECT NULL::INT, 100::INT, 'a',
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 86_400_000_000L)
                    FROM long_sequence(150)
                    """);
            final String opaqueIdxSql = "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN "
                    + "(SELECT * FROM p3s_idx WHERE sym IN ('a', 'b')) b ON m.v > b.u WHERE m.k = b.k";
            assertQuery(opaqueIdxSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            count\tcount1\tcount2
                            0\t150\t150
                            """);

            // Part B: Tight byte-budget Parquet slave (64KB and 0-byte budget) with 16 wide
            // partitions (~16KB each), plus mixed native/Parquet partitions.
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                execute("CREATE TABLE p3s_wide (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO p3s_wide
                        SELECT NULL::INT, (100 + (x % 5))::INT, x, x * 2, x * 3,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 256) * 86_400_000_000L + ((x - 1) % 256) * 1_000L)
                        FROM long_sequence(4_096)
                        """);
                // Convert first 12 partitions to Parquet and keep last 4 native (mixed table).
                execute("ALTER TABLE p3s_wide CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-13T00:00:00.000000Z'");

                final String wideSql = "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN p3s_wide b ON m.v > b.u WHERE m.k = b.k";
                final String expectedWide = """
                        count\tcount1\tcount2
                        0\t4096\t4096
                        """;

                // 64KB budget (fits ~2-3 decoded frames at a time)
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                assertQuery(wideSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns(expectedWide);
                try (RecordCursorFactory factory = compile(wideSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_096L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        // Unbounded batch would thrash 12 frames x 20 master rows = ~240 evictions.
                        Assert.assertTrue("expected bounded byte-budget slave evictions (< 80), got " + evictions,
                                evictions < 80L);
                    }
                }

                // 0-byte budget (forces 1 Parquet frame per batch while grouping all rows in that frame)
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 0L);
                assertQuery(wideSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns(expectedWide);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

            // Part C: Pool discovery through every modified random-access slave wrapper cursor.
            final String[][] wrapperCases = {
                    // AsyncFilteredRecordCursor
                    {
                            "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN (SELECT * FROM p3s_pq300 WHERE u > 50) b ON m.v > b.u WHERE m.k = b.k",
                            "Async", "300"
                    },
                    // AsyncFilteredNegativeLimitRecordCursor
                    {
                            "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN (SELECT * FROM p3s_pq300 WHERE u > 50 LIMIT -40) b ON m.v > b.u WHERE m.k = b.k",
                            "Async", "40"
                    },
                    // LimitRecordCursor
                    {
                            "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN (SELECT * FROM p3s_pq300 LIMIT 40) b ON m.v > b.u WHERE m.k = b.k",
                            "Limit", "40"
                    },
                    // VirtualFunctionRecordCursor
                    {
                            "SELECT count(m.v), count(b.u2), count() FROM p3s_m m FULL JOIN (SELECT k, u + 1 u2 FROM p3s_pq300) b ON m.v > b.u2 WHERE m.k = b.k",
                            "VirtualRecord", "300"
                    },
                    // EncodedSortLightRecordCursor (non-monotonic frame order + frame-set dedup)
                    {
                            "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN (SELECT k, u FROM p3s_wide ORDER BY u) b ON m.v > b.u WHERE m.k = b.k",
                            "Encode sort light", "4096"
                    },
            };
            for (String[] wc : wrapperCases) {
                final String sql = wc[0];
                final String planToken = wc[1];
                final String expectedCnt = wc[2];
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", planToken)
                        .returns("count\tcount1\tcount2\n0\t" + expectedCnt + "\t" + expectedCnt + "\n");
                try (RecordCursorFactory factory = compile(sql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals("expected both master and slave pools for " + planToken, 2, pools.size());
                    }
                }
            }

            // FilteredRecordCursor (serial filter wrapper)
            final boolean isPrevParallelFilter = sqlExecutionContext.isParallelFilterEnabled();
            ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(false);
            try {
                final String serialSlaveSql = "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN (SELECT * FROM p3s_pq300 WHERE u > 50) b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(serialSlaveSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "Filter filter:")
                        .returns("""
                                count\tcount1\tcount2
                                0\t300\t300
                                """);
                try (RecordCursorFactory factory = compile(serialSlaveSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(isPrevParallelFilter);
            }

            // Pool-less random-access slave (GroupBy MapRecordCursor) hits the unknown-slave fallback path cleanly.
            execute("CREATE TABLE p3s_gb (id INT, k INT, u INT)");
            execute("INSERT INTO p3s_gb SELECT x::INT, NULL::INT, 100::INT FROM long_sequence(150)");
            final String poolLessSql = "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN (SELECT id, k, max(u) u FROM p3s_gb GROUP BY id, k) b ON m.v > b.u WHERE m.k = b.k";
            assertQuery(poolLessSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "GroupBy")
                    .returns("""
                            count\tcount1\tcount2
                            0\t150\t150
                            """);
            try (RecordCursorFactory factory = compile(poolLessSql, false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    Assert.assertEquals("expected only master pool (pool-less GroupBy slave)", 1, pools.size());
                }
            }

            // LiveViewRecordCursor and AsyncTailWindowRecordCursor forward their underlying
            // PageFrameMemoryPool via collectFrameMemoryPools().
            execute("CREATE TABLE p3s_lv_base (k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO p3s_lv_base VALUES (NULL, 100, '2025-01-01T00:00:00.000000Z'), (1, 100, '2025-01-02T00:00:00.000000Z')");
            drainWalQueue();
            execute("CREATE LIVE VIEW p3s_lv FLUSH EVERY 1s START FROM BEGINNING AS "
                    + "SELECT k, u, ts, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS cnt FROM p3s_lv_base");
            drainWalQueue();
            try (RecordCursorFactory factory = compile("SELECT m.v, b.u FROM p3s_m m FULL JOIN p3s_lv b ON m.v > b.u WHERE m.k = b.k", false);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                cursor.collectFrameMemoryPools(pools);
                Assert.assertEquals("expected master + LiveView diskCursor pool", 2, pools.size());
            }
            // AsyncTailWindowRecordCursor: LIMIT -2 over an async-filtered LEFT JOIN master.
            execute("CREATE TABLE p3s_tw_m (x LONG, k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p3s_tw_m SELECT x, 1::INT, 50::INT, ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000L) FROM long_sequence(100)");
            final boolean savedParallelHashJoin = sqlExecutionContext.isParallelHashJoinEnabled();
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            try (RecordCursorFactory factory = compile("SELECT m.v, b.u FROM (SELECT * FROM p3s_tw_m WHERE x > 0) m LEFT JOIN p3s_idx b ON m.k = b.k LIMIT -2", false);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                cursor.collectFrameMemoryPools(pools);
                Assert.assertEquals("expected AsyncTailWindowRecordCursor master pool + slave pool", 2, pools.size());
            } finally {
                sqlExecutionContext.setParallelHashJoinEnabled(savedParallelHashJoin);
            }
        });
    }

    @Test
    public void testPhase3PinnedFramesMixedSortedAllWrappersTypeCastsAndBreakerRecovery() throws Exception {
        // Covers:
        // 1) All-Parquet WAL slave >256 frames (default 256MB cache) + oversized 70KB last frame
        //    under 64KB cache: unbindAll() releases Phase 1/2 pins and avoids O(M) decode thrashing.
        // 2) Speculative lookahead guard (0.5*budget < frameSize < budget): 1x Phase 3 decodes.
        // 3) Mixed native/Parquet sorted slave (ORDER BY u): native frames bypass Parquet caps.
        // 4) Pool discovery & bounded evictions across all random-access slave wrappers
        //    (AsyncTopK, EncodedSortLimitedLight, LongTopK, FilterOnSubQuery, LatestBySubQuery,
        //    LatestByLight, ExtraNullColumn, CachedWindowLight, DistinctTimeSeries,
        //    LimitedSizeSortedLight, LimitedSizePartiallySortedLight, SortedLight).
        // 5) Parquet ALTER COLUMN TYPE cache-hit navigation across differently-typed partitions.
        // 6) Mid-Phase-3 circuit-breaker trip does not leak unresolved candidates on retry and
        //    recovers cleanly on toTop(), plus factory reuse across CONVERT PARTITION TO PARQUET.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3w_m (k INT, v INT)");
            execute("INSERT INTO p3w_m SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(20)");

            // 1. All-Parquet WAL table with 260 hourly partitions (>256-frame SCATTERED cap).
            execute("CREATE TABLE p3w_wal_pq (k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("""
                    INSERT INTO p3w_wal_pq
                    SELECT NULL::INT, 100::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 3_600_000_000L)
                    FROM long_sequence(260)
                    """);
            drainWalQueue();
            execute("ALTER TABLE p3w_wal_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            final String walPqSql = "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN p3w_wal_pq b ON m.v > b.u WHERE m.k = b.k";
            assertQuery(walPqSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            count\tcount1\tcount2
                            0\t260\t260
                            """);
            try (RecordCursorFactory factory = compile(walPqSql, false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    cursor.collectFrameMemoryPools(pools);
                    Assert.assertEquals(2, pools.size());
                    final PageFrameMemoryPool slavePool = pools.getQuick(1);
                    final long genBefore = slavePool.getBindGeneration();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(260L, cursor.getRecord().getLong(2));
                    Assert.assertFalse(cursor.hasNext());
                    final long evictions = slavePool.getBindGeneration() - genBefore;
                    // Without unbindAll(), the pinned last Parquet frame causes ~3_400 evictions.
                    Assert.assertTrue("expected <= 30 slave evictions with unbindAll(), got " + evictions,
                            evictions <= 30L);
                }
            }

            // 2. Speculative lookahead guard (0.5*budget < frameSize < budget) + oversized last frame.
            execute("CREATE TABLE p3w_mid (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3w_mid
                    SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 680) * 86_400_000_000L + ((x - 1) % 680) * 1_000L)
                    FROM long_sequence(12 * 680)
                    """);
            // Add a 13th oversized partition (>64KB) at the end to verify unbindAll() frees it too.
            execute("""
                    INSERT INTO p3w_mid
                    SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                           ('2025-01-20T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                    FROM long_sequence(2_200)
                    """);
            execute("ALTER TABLE p3w_mid CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                // 36KB budget with ~24KB frames (0.5*budget < frame < budget): each frame decodes once.
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 36L * 1024L);
                final String midSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3w_m m FULL JOIN (SELECT * FROM p3w_mid WHERE u > 0) b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(midSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                0\t10360\t10360\t10360
                                """);
                try (RecordCursorFactory factory = compile(midSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(10_360L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected <= 30 slave evictions (no lookahead thrash), got " + evictions,
                                evictions <= 30L);
                    }
                }

                // 3. Mixed native + Parquet sorted slave under 0B budget: native rows never split batches.
                execute("CREATE TABLE p3w_mixed (k INT, u INT, ord INT, p1 LONG, p2 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO p3w_mixed
                        SELECT NULL::INT, 100::INT, ((x - 1) % 200)::INT, x, x * 2,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000L)
                        FROM long_sequence(800)
                        """);
                // Convert only day 1 to Parquet; days 2..4 remain native. ORDER BY ord interleaves all 4.
                execute("ALTER TABLE p3w_mixed CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-02T00:00:00.000000Z'");
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 0L);
                final String mixedSortedSql = "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, ord FROM p3w_mixed ORDER BY ord) b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(mixedSortedSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "Encode sort light")
                        .returns("""
                                count\tcount1\tcount2
                                0\t800\t800
                                """);
                try (RecordCursorFactory factory = compile(mixedSortedSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(800L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals("expected 0 Parquet evictions when only 1 Parquet frame mixes with native frames",
                                0L, slavePool.getBindGeneration() - genBefore);
                    }
                }

                // 4. Pool discovery & bounded evictions through all newly wired random-access wrappers.
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                execute("CREATE TABLE p3w_pq16 (k INT, u INT, sym SYMBOL INDEX, ord LONG, p1 LONG, p2 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3w_pq16
                        SELECT NULL::INT, 100::INT, 's' || (x % 4), x, x * 2, x * 3,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 256) * 86_400_000_000L + ((x - 1) % 256) * 1_000L)
                        FROM long_sequence(16 * 256)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3w_pq16 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                execute("CREATE TABLE p3w_syms (s SYMBOL)");
                execute("INSERT INTO p3w_syms VALUES ('s0'), ('s1'), ('s2'), ('s3')");
                execute("CREATE TABLE p3w_empty_wj (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

                final String[][] extraWrappers = {
                        // AsyncTopKRecordCursor (ORDER BY ... LIMIT)
                        {
                                "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, p1, ts FROM p3w_pq16 ORDER BY ts, p1 LIMIT 4096) b ON m.v > b.u WHERE m.k = b.k",
                                "4096"
                        },
                        // EncodedSortLimitedLightRecordCursor (ORDER BY ... LIMIT offset, hi)
                        {
                                "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, p1, ts FROM p3w_pq16 ORDER BY ts, p1 LIMIT 10, 4096) b ON m.v > b.u WHERE m.k = b.k",
                                "4086"
                        },
                        // FilterOnSubQueryRecordCursorFactory
                        {
                                "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, p1 FROM p3w_pq16 WHERE sym IN (SELECT s FROM p3w_syms)) b ON m.v > b.u WHERE m.k = b.k",
                                "4096"
                        },
                        // LatestBySubQueryRecordCursorFactory
                        {
                                "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, p1, sym, ts FROM p3w_pq16 WHERE sym IN (SELECT s FROM p3w_syms) LATEST ON ts PARTITION BY sym) b ON m.v > b.u WHERE m.k = b.k",
                                "4"
                        },
                        // LatestByLightRecordCursorFactory (LATEST ON over subquery)
                        {
                                "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, sym, ts FROM (SELECT k, u, sym, ts FROM p3w_pq16 WHERE u > 0) LATEST ON ts PARTITION BY sym) b ON m.v > b.u WHERE m.k = b.k",
                                "4"
                        },
                        // ExtraNullColumnRecordCursor (WINDOW JOIN ... ON 1 = 0)
                        {
                                "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT a.k, a.u, a.p1, sum(w.x) sw FROM p3w_pq16 a WINDOW JOIN p3w_empty_wj w ON 1 = 0 RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW) b ON m.v > b.u WHERE m.k = b.k",
                                "4096"
                        },
                        // CachedWindowLightRecordCursorFactory (with resolveBaseRowId mapping!)
                        {
                                "SELECT count(m.v), count(b.u + b.sw), count() FROM p3w_m m FULL JOIN (SELECT k, u, p1, p2, ord, ts, sum(u) OVER (ORDER BY u) sw FROM p3w_pq16) b ON m.v > b.u WHERE m.k = b.k",
                                "4096"
                        },
                        // DistinctTimeSeriesRecordCursorFactory over CachedWindowLightRecordCursorFactory
                        {
                                "SELECT count(m.v), count(b.u + b.sw), count() FROM p3w_m m FULL JOIN (SELECT DISTINCT k, u, p1, p2, ord, ts, sum(u) OVER (ORDER BY u) sw FROM p3w_pq16) b ON m.v > b.u WHERE m.k = b.k",
                                "4096"
                        },
                };
                for (String[] wc : extraWrappers) {
                    assertQuery(wc[0])
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("count\tcount1\tcount2\n0\t" + wc[1] + "\t" + wc[1] + "\n");
                    try (RecordCursorFactory factory = compile(wc[0], false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals("expected 2 pools for " + wc[0], 2, pools.size());
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(Long.parseLong(wc[1]), cursor.getRecord().getLong(2));
                            Assert.assertFalse(cursor.hasNext());
                            final long evictions = slavePool.getBindGeneration() - genBefore;
                            Assert.assertTrue("expected bounded slave evictions (< 200) for " + wc[0]
                                    + ", got " + evictions, evictions < 200L);
                        }
                    }
                }

                // Stronger DistinctTimeSeriesRecordCursor.resolveBaseRowId() regression guard:
                // M = 200 master rows over 16 Parquet partitions under 64KB budget causes >500 evictions
                // if DistinctTimeSeries omits resolveBaseRowId() (mapping all logical rowIds to frame 0).
                execute("CREATE TABLE p3w_m200 (k INT, v INT)");
                execute("INSERT INTO p3w_m200 SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(200)");
                final String distinctWindowSql = "SELECT count(m.v), count(b.u + b.sw), count() FROM p3w_m200 m FULL JOIN "
                        + "(SELECT DISTINCT k, u, p1, p2, ord, ts, sum(u) OVER (ORDER BY u) sw FROM p3w_pq16) b "
                        + "ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(distinctWindowSql, false)) {
                    assertPlanContains(factory, "Hash Full Outer Join Light");
                    assertPlanContains(factory, "impliedKey: true");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_096L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected < 100 slave evictions with DistinctTimeSeries.resolveBaseRowId(), got "
                                + evictions, evictions < 100L);
                    }
                }

                // LongTopKRecordCursor, SortKeyMaterializingRecordCursor, and legacy sort cursors
                // (SortedLight, LimitedSizeSortedLight, LimitedSizePartiallySortedLight).
                final boolean isSavedEncodedSort = configuration.isSqlOrderBySortEnabled();
                final boolean isSavedParallelTopK = configuration.isSqlParallelTopKEnabled();
                try {
                    // LongTopK over GroupBy (recordCursorSupportsLongTopK() is implemented by GroupBy).
                    final String longTopKSql = "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT ord, k, max(u) u FROM p3w_pq16 GROUP BY ord, k ORDER BY ord LIMIT 100) b ON m.v > b.u WHERE m.k = b.k";
                    assertQuery(longTopKSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "Long Top K")
                            .returns("""
                                    count\tcount1\tcount2
                                    0\t100\t100
                                    """);
                    try (RecordCursorFactory factory = compile(longTopKSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertEquals("expected master pool for LongTopK over pool-less GroupBy", 1, pools.size());
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(100L, cursor.getRecord().getLong(2));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }

                    setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, "false");
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED, "false");
                    final String[][] legacySortSqls = {
                            // SortedLightRecordCursor
                            {
                                    "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, ord FROM p3w_pq16 ORDER BY ord) b ON m.v > b.u WHERE m.k = b.k",
                                    "4096"
                            },
                            // SortKeyMaterializingRecordCursor (complex numeric sort key under legacy SortedLight)
                            {
                                    "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, (p1 * 3 + p2 * 5 + ord * 7 + (p1 % 11) * (p2 % 13)) sk FROM p3w_pq16 ORDER BY sk) b ON m.v > b.u WHERE m.k = b.k",
                                    "4096"
                            },
                            // LimitedSizeSortedLightRecordCursor (offset limit)
                            {
                                    "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, ord FROM p3w_pq16 ORDER BY ord LIMIT 0, 100) b ON m.v > b.u WHERE m.k = b.k",
                                    "100"
                            },
                            // LimitedSizePartiallySortedLightRecordCursor
                            {
                                    "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN (SELECT k, u, ts, p1 FROM p3w_pq16 ORDER BY ts, p1 LIMIT 100) b ON m.v > b.u WHERE m.k = b.k",
                                    "100"
                            },
                    };
                    for (String[] pair : legacySortSqls) {
                        try (RecordCursorFactory factory = compile(pair[0], false)) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                                cursor.collectFrameMemoryPools(pools);
                                Assert.assertEquals("expected 2 pools for legacy sort " + pair[0], 2, pools.size());
                                final PageFrameMemoryPool slavePool = pools.getQuick(1);
                                final long genBefore = slavePool.getBindGeneration();
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(Long.parseLong(pair[1]), cursor.getRecord().getLong(2));
                                Assert.assertFalse(cursor.hasNext());
                                final long evictions = slavePool.getBindGeneration() - genBefore;
                                Assert.assertTrue("expected bounded legacy sort evictions (< 200) for " + pair[0]
                                        + ", got " + evictions, evictions < 200L);
                            }
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, String.valueOf(isSavedEncodedSort));
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED, String.valueOf(isSavedParallelTopK));
                }

                // Tight 1-frame budget after unbindAll(): 4 wide Parquet frames (~16KB each) under
                // 20KB budget (fits only 1 frame per batch); multi-frame unbindAll() thrashing is
                // verified on p3u_pq below.
                execute("CREATE TABLE p3w_pin4 (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3w_pin4
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 400) * 86_400_000_000L + ((x - 1) % 400) * 1_000L)
                        FROM long_sequence(1_600)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3w_pin4 CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 20L * 1024L);
                final String pin4Sql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3), count() FROM p3w_m m FULL JOIN p3w_pin4 b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(pin4Sql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1_600L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected <= 12 slave evictions with unbindAll(), got " + evictions,
                                evictions <= 12L);
                    }
                }

                // Asymmetric Parquet frame sizes under 64KB budget (WAL so every partition converts):
                //   - Day 1 = 3_000 rows (~120KB, oversized) -> evicted during Phase 1 when Day 3 decodes
                //   - Day 2 = 20 rows (~800B, tiny) -> LIFO visits Day 2 first, then Day 1 is COLD
                //     and sized via getKnownFrameDecodedBytes() before decoding to avoid evicting Day 2.
                //   - Day 3 = 1_500 rows (~60KB) -> evicts Day 1 at end of Phase 1.
                execute("CREATE TABLE p3w_asym (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3w_asym
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(3_000)
                        """);
                execute("""
                        INSERT INTO p3w_asym
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(20)
                        """);
                execute("""
                        INSERT INTO p3w_asym
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-03T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(1_500)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3w_asym CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                final String asymSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() FROM p3w_m m FULL JOIN p3w_asym b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(asymSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                0\t4520\t4520\t4520
                                """);
                try (RecordCursorFactory factory = compile(asymSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                        cursor.collectFrameMemoryPools(pools);
                        Assert.assertEquals(2, pools.size());
                        final PageFrameMemoryPool slavePool = pools.getQuick(1);
                        final long genBefore = slavePool.getBindGeneration();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_520L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                        final long evictions = slavePool.getBindGeneration() - genBefore;
                        Assert.assertTrue("expected <= 15 evictions on asymmetric cold-frame fallback, got " + evictions,
                                evictions <= 15L);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

            // 5. Parquet ALTER COLUMN TYPE cache-hit navigation (per-frame DecodedFrameBuffers
            //    hasTypeCasts/sourceColumnTypes) on a WAL table:
            //    partition 1 stores u as VARCHAR (lazy cast to INT) and tag as LONG (lazy cast to VARCHAR);
            //    partition 2 stores native INT and VARCHAR; Phase 3 alternates cache hits between them,
            //    and an AsyncFilter late-materialization query also exercises remapRemainingColumns().
            execute("CREATE TABLE p3w_cast (id INT, k INT, u VARCHAR, tag LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO p3w_cast VALUES (1, NULL, '100', 11, '2025-01-01T00:00:00.000000Z'), (2, NULL, '5', 22, '2025-01-01T01:00:00.000000Z')");
            drainWalQueue();
            execute("ALTER TABLE p3w_cast CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();
            execute("ALTER TABLE p3w_cast ALTER COLUMN u TYPE INT");
            execute("ALTER TABLE p3w_cast ALTER COLUMN tag TYPE VARCHAR");
            drainWalQueue();
            execute("INSERT INTO p3w_cast VALUES (3, null, 200, '33', '2025-01-02T00:00:00.000000Z'), (4, null, 3, '44', '2025-01-02T01:00:00.000000Z')");
            drainWalQueue();
            execute("ALTER TABLE p3w_cast CONVERT PARTITION TO PARQUET WHERE ts >= '2025-01-02T00:00:00.000000Z'");
            drainWalQueue();
            final String castSql = "SELECT m.v, b.id, b.u, b.tag FROM p3w_m m FULL JOIN p3w_cast b ON m.v > b.u WHERE m.k = b.k ORDER BY 2";
            assertQuery(castSql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            v\tid\tu\ttag
                            null\t1\t100\t11
                            null\t3\t200\t33
                            """);
            final String castLateMatSql = "SELECT m.v, b.id, b.u, b.tag FROM p3w_m m FULL JOIN (SELECT * FROM p3w_cast WHERE id > 0) b ON m.v > b.u WHERE m.k = b.k ORDER BY 2";
            assertQuery(castLateMatSql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            v\tid\tu\ttag
                            null\t1\t100\t11
                            null\t3\t200\t33
                            """);

            // 6. Mid-Phase-3 circuit-breaker trip (N3): 10 slave rows guarantee batches of 2 and 4
            //    enter resolvePhase3Batch(); subsequent hasNext() without toTop() must not leak
            //    unresolved candidates, and toTop() recovers cleanly.
            execute("CREATE TABLE p3w_brk_m (k INT, v INT)");
            execute("INSERT INTO p3w_brk_m VALUES (1, 100), (2, 100), (3, 100)");
            execute("CREATE TABLE p3w_brk_b (id INT, k INT, u INT)");
            execute("INSERT INTO p3w_brk_b SELECT x::INT, NULL::INT, (x * 5)::INT FROM long_sequence(10)");
            final String brkSql = "SELECT m.v, b.id FROM p3w_brk_m m FULL JOIN p3w_brk_b b ON m.v > b.u WHERE m.k = b.k";
            final SqlExecutionCircuitBreaker prevBreaker = sqlExecutionContext.getCircuitBreaker();
            for (boolean isFullFat : new boolean[]{false, true}) {
                // Count statefulThrowExceptionIfTripped() calls in a clean run, then trip near the
                // end (inside resolvePhase3Batch) on a fresh cursor.
                final AtomicLong cleanTrips = new AtomicLong();
                final CountingSqlExecutionCircuitBreaker measure = new CountingSqlExecutionCircuitBreaker(prevBreaker) {
                    @Override
                    public void statefulThrowExceptionIfTripped() {
                        super.statefulThrowExceptionIfTripped();
                        cleanTrips.incrementAndGet();
                    }
                };
                ((SqlExecutionContextImpl) sqlExecutionContext).with(measure);
                try (RecordCursorFactory factory = compile(brkSql, isFullFat)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                }
                final long tripAt = Math.max(1L, cleanTrips.get() - 2L);
                final AtomicLong calls = new AtomicLong();
                final AtomicInteger tripped = new AtomicInteger();
                final CountingSqlExecutionCircuitBreaker oneShot = new CountingSqlExecutionCircuitBreaker(prevBreaker) {
                    @Override
                    public void statefulThrowExceptionIfTripped() {
                        super.statefulThrowExceptionIfTripped();
                        if (calls.incrementAndGet() == tripAt && tripped.compareAndSet(0, 1)) {
                            throw CairoException.nonCritical().put("synthetic mid-phase3 trip");
                        }
                    }
                };
                ((SqlExecutionContextImpl) sqlExecutionContext).with(oneShot);
                try (RecordCursorFactory factory = compile(brkSql, isFullFat)) {
                    final RecordCursorFactory directFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                    try (RecordCursor cursor = directFactory.getCursor(sqlExecutionContext)) {
                        try {
                            while (cursor.hasNext()) {
                                Assert.fail("all slave rows are suppressed; no row should emit");
                            }
                            Assert.fail("expected synthetic mid-phase3 breaker trip");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "synthetic mid-phase3 trip");
                        }
                        // Without toTop(), unresolved candidates must never leak as false survivors.
                        Assert.assertFalse("unresolved candidates leaked after exception (fullFat=" + isFullFat + ")",
                                cursor.hasNext());
                        // After toTop(), cursor replays cleanly and returns 0 rows.
                        cursor.toTop();
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                }
            }

            // 7. Compiled factory reuse across ALTER TABLE CONVERT PARTITION TO PARQUET.
            execute("CREATE TABLE p3w_conv (k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3w_conv
                    SELECT NULL::INT, 100::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 50) * 86_400_000_000L + ((x - 1) % 50) * 1_000L)
                    FROM long_sequence(200)
                    """);
            final String convSql = "SELECT count(m.v), count(b.u), count() FROM p3w_m m FULL JOIN p3w_conv b ON m.v > b.u WHERE m.k = b.k";
            try (RecordCursorFactory factory = compile(convSql, false)) {
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        execute("ALTER TABLE p3w_conv CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(200L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testPhase3SetWrapperPoolsAndEarlyStopBoundedWork() throws Exception {
        // Covers:
        // 1) All 8 AbstractSetRecordCursor subclasses (EXCEPT, EXCEPT ALL, INTERSECT, INTERSECT ALL
        //    with and without type cast, plus EXCEPT over CachedWindowLight) forwarding
        //    collectFrameMemoryPools() and resolveBaseRowId() to bound Parquet evictions to O(1).
        // 2) Online work-bounded Phase 3 doubling through UNION ALL, UNION, EXCEPT, INTERSECT,
        //    nested Limit->Filter->Limit, Distinct(earlyExit), Window, NestedLoopRightJoin,
        //    all scalar subquery variants (incl. non-designated TIMESTAMP), and WHERE + LIMIT.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3u_m (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3u_m
                    SELECT (1 + (x % 50))::INT, 50::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                    FROM long_sequence(1_000)
                    """);

            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                // Part 1: All 8 AbstractSetRecordCursor subclasses over 10-partition Parquet slave.
                execute("CREATE TABLE p3u_pq (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3u_pq
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 256) * 86_400_000_000L + ((x - 1) % 256) * 1_000L)
                        FROM long_sequence(2_560)
                        """);
                drainWalQueue();
                execute("ALTER TABLE p3u_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();

                execute("CREATE TABLE p3u_empty (k INT, u INT, p1 LONG, p2 LONG, p3 LONG)");
                execute("CREATE TABLE p3u_empty_cast (k INT, u LONG, p1 LONG, p2 LONG, p3 LONG)");
                execute("CREATE TABLE p3u_match (k INT, u INT, p1 LONG, p2 LONG, p3 LONG)");
                execute("INSERT INTO p3u_match SELECT k, u, p1, p2, p3 FROM p3u_pq");
                execute("CREATE TABLE p3u_match_cast (k INT, u LONG, p1 LONG, p2 LONG, p3 LONG)");
                execute("INSERT INTO p3u_match_cast SELECT k, u::LONG, p1, p2, p3 FROM p3u_pq");
                execute("CREATE TABLE p3u_win_empty (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, sw LONG)");

                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 32L * 1024L);
                final String[] setSlaveSqls = {
                        // ExceptRecordCursor & ExceptCastRecordCursor
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq EXCEPT SELECT k, u, p1, p2, p3 FROM p3u_empty) b ON m.v > b.u WHERE m.k = b.k",
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq EXCEPT SELECT k, u, p1, p2, p3 FROM p3u_empty_cast) b ON m.v > b.u WHERE m.k = b.k",
                        // ExceptAllRecordCursor & ExceptAllCastRecordCursor
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq EXCEPT ALL SELECT k, u, p1, p2, p3 FROM p3u_empty) b ON m.v > b.u WHERE m.k = b.k",
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq EXCEPT ALL SELECT k, u, p1, p2, p3 FROM p3u_empty_cast) b ON m.v > b.u WHERE m.k = b.k",
                        // IntersectRecordCursor & IntersectCastRecordCursor
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq INTERSECT SELECT k, u, p1, p2, p3 FROM p3u_match) b ON m.v > b.u WHERE m.k = b.k",
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq INTERSECT SELECT k, u, p1, p2, p3 FROM p3u_match_cast) b ON m.v > b.u WHERE m.k = b.k",
                        // IntersectAllRecordCursor & IntersectAllCastRecordCursor
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq INTERSECT ALL SELECT k, u, p1, p2, p3 FROM p3u_match) b ON m.v > b.u WHERE m.k = b.k",
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN (SELECT k, u, p1, p2, p3 FROM p3u_pq INTERSECT ALL SELECT k, u, p1, p2, p3 FROM p3u_match_cast) b ON m.v > b.u WHERE m.k = b.k",
                        // Except over CachedWindowLight (exercises resolveBaseRowId() delegation)
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN ((SELECT k, u, p1, p2, p3, sum(u) OVER (ORDER BY u) sw FROM p3u_pq) EXCEPT (SELECT k, u, p1, p2, p3, sw FROM p3u_win_empty)) b ON m.v > b.u WHERE m.k = b.k",
                };
                for (String sql : setSlaveSqls) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2
                                    0\t2560\t2560
                                    """);
                    try (RecordCursorFactory factory = compile(sql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                            cursor.collectFrameMemoryPools(pools);
                            Assert.assertTrue("expected >= 2 pools for " + sql, pools.size() >= 2);
                            final PageFrameMemoryPool slavePool = pools.getQuick(1);
                            final long genBefore = slavePool.getBindGeneration();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2_560L, cursor.getRecord().getLong(2));
                            Assert.assertFalse(cursor.hasNext());
                            final long evictions = slavePool.getBindGeneration() - genBefore;
                            // Without AbstractSetRecordCursor forwarding, 1_000 master rows thrash > 5_000 evictions.
                            Assert.assertTrue("expected O(1) evictions (< 80) for " + sql + ", got " + evictions,
                                    evictions < 80L);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

            // Part 2: Early-stop O(M) bounds across every streaming wrapper, NestedLoopRightJoin,
            // scalar subquery (including non-designated TIMESTAMP comparisons), and unannounced 1-row fetch.
            execute("CREATE TABLE p3u_b (id INT, k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3u_b
                    SELECT x::INT, NULL::INT, 100::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                    FROM long_sequence(2_000)
                    """);
            execute("CREATE TABLE p3u_emp (v INT, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p3u_nl (a INT)");
            execute("INSERT INTO p3u_nl SELECT x::INT FROM long_sequence(5)");

            final String baseJoin = "SELECT m.v, b.id FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k";
            final String[] limitedWrapperSqls = {
                    // UNION ALL (empty + join) LIMIT 1
                    "SELECT * FROM ((SELECT v, id FROM p3u_emp) UNION ALL (" + baseJoin + ")) LIMIT 1",
                    // UNION (join + empty) LIMIT 1
                    "SELECT * FROM ((" + baseJoin + ") UNION (SELECT v, id FROM p3u_emp)) LIMIT 1",
                    // EXCEPT LIMIT 1
                    "SELECT * FROM ((" + baseJoin + ") EXCEPT (SELECT v, id FROM p3u_emp)) LIMIT 1",
                    // INTERSECT LIMIT 1
                    "SELECT * FROM ((" + baseJoin + ") INTERSECT (SELECT NULL::INT v, x::INT id FROM long_sequence(2_000))) LIMIT 1",
                    // Nested Limit(1) -> Filter -> Limit(100_000) -> FULL JOIN
                    "SELECT * FROM (SELECT * FROM (" + baseJoin + " LIMIT 100_000) WHERE id > 0) LIMIT 1",
                    // Distinct with earlyExit pushdown (LIMIT 1) over streaming Window
                    "SELECT DISTINCT v, id, lag(id) OVER () FROM (" + baseJoin + ") LIMIT 1",
                    // Streaming Window (row_number) + LIMIT 1
                    "SELECT v, id, row_number() OVER () rn FROM (" + baseJoin + ") LIMIT 1",
                    // Non-equi RIGHT JOIN (NestedLoopRightJoin) with implied-key FULL JOIN as outer slave
                    "SELECT x.a, s.v, s.id FROM p3u_nl x RIGHT JOIN (" + baseJoin + ") s ON x.a > s.id LIMIT 1",
                    // Scalar subquery reading at most 1 row via AbstractScalarCursorFunction
                    "SELECT 1 FROM long_sequence(1) WHERE 0 < (SELECT b.id FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k LIMIT 1)",
            };

            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String sql : limitedWrapperSqls) {
                    final long[] stats = countRowsAndBreakerChecks(sql, isFullFat);
                    Assert.assertEquals("expected 1 row for " + sql, 1L, stats[0]);
                    // Without online 2x doubling starting at 1, batchSize=2_000 x M=1_000 exceeds 2_000_000 checks.
                    Assert.assertTrue("expected O(M) checks (< 50_000) for limited wrapper " + sql
                            + ", got " + stats[1] + " (fullFat=" + isFullFat + ")", stats[1] < 50_000L);
                }

                // Multi-row scalar subqueries (no inner LIMIT) fail fast on row 2 in O(M) checks
                // across numeric, boolean, designated-timestamp, and non-designated-timestamp comparisons.
                final String[] multiRowScalarSqls = {
                        "SELECT 1 FROM long_sequence(1) WHERE 0 < (SELECT b.id FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k)",
                        "SELECT 1 FROM long_sequence(1) WHERE (SELECT b.id > 0 FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k)",
                        "SELECT 1 FROM p3u_m WHERE ts < (SELECT b.ts FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k)",
                        "SELECT 1 FROM long_sequence(1) WHERE '2025-01-01T00:00:00.000000Z'::TIMESTAMP = (SELECT b.ts FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k)",
                        "SELECT 1 FROM long_sequence(1) WHERE '2025-01-01T00:00:00.000000Z'::TIMESTAMP < (SELECT b.ts FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k)",
                        "SELECT 1 FROM long_sequence(1) WHERE '2025-01-01T00:00:00.000000Z'::TIMESTAMP > (SELECT b.ts FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k)",
                        "SELECT 1 FROM long_sequence(1) WHERE '2025-01-01T00:00:00.000000Z'::TIMESTAMP BETWEEN (SELECT b.ts FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k) AND '2025-01-02T00:00:00.000000Z'::TIMESTAMP",
                        "SELECT 1 FROM long_sequence(1) WHERE NULL = (SELECT b.ts FROM p3u_m m FULL JOIN p3u_b b ON m.v > b.u WHERE m.k = b.k)",
                };
                for (String scalarSql : multiRowScalarSqls) {
                    final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
                    final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(prev);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                    try (RecordCursorFactory factory = compile(scalarSql, isFullFat)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                            Assert.fail("expected scalar sub-query error for " + scalarSql);
                        } catch (SqlException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "scalar sub-query returned more than one row");
                        }
                        Assert.assertTrue("expected O(M) checks (< 50_000) for scalar subquery " + scalarSql
                                        + ", got " + counting.getCheckCount() + " (fullFat=" + isFullFat + ")",
                                counting.getCheckCount() < 50_000L);
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                    }
                }

                // Unannounced 1-row fetch (no expectLimitedIteration() call, matching PGWire fetchSize=1
                // or HTTP /exec?limit=0,1): reading 1 row must stay O(M), not O(2_000 * M).
                final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
                final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(prev);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                try (RecordCursorFactory factory = compile(baseJoin, isFullFat)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? 1 : 2_000, cursor.getRecord().getInt(1));
                    }
                    Assert.assertTrue("expected unannounced 1-row fetch checks < 50_000, got "
                            + counting.getCheckCount() + " (fullFat=" + isFullFat + ")", counting.getCheckCount() < 50_000L);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }

                // Sparse suppressed prefix + surviving tail with outer WHERE + LIMIT 7:
                // online 2x doubling never leaps to 4_096 on the first surviving row.
                execute("DROP TABLE IF EXISTS p3u_sparse");
                execute("CREATE TABLE p3u_sparse (id INT, k INT, u INT)");
                execute("""
                        INSERT INTO p3u_sparse
                        SELECT x::INT, NULL::INT,
                               CASE WHEN x <= 50 OR x >= 1_951 THEN 10 ELSE 100 END
                        FROM long_sequence(2_000)
                        """);
                final String sparseWhereLimSql = "SELECT m.v, b.id FROM p3u_m m FULL JOIN p3u_sparse b ON m.v > b.u WHERE m.k = b.k AND m.v IS NULL LIMIT 7";
                final long[] sparseStats = countRowsAndBreakerChecks(sparseWhereLimSql, isFullFat);
                Assert.assertEquals(7L, sparseStats[0]);
                // Unclamped 4_096 jump would exceed 1_500_000 checks; online 2x doubling stays < 150_000.
                Assert.assertTrue("expected bounded sparse WHERE+LIMIT checks (< 150_000), got " + sparseStats[1]
                        + " (fullFat=" + isFullFat + ")", sparseStats[1] < 150_000L);
            }
        });
    }

    @Test
    public void testPhase3SuppressedPrefixWorkBoundedEarlyStopAndDeferredDrain() throws Exception {
        // Guards against O(B * M) ON-filter amplification when a Phase 3 NULL-key slave scan starts
        // with P early-suppressed rows (k << M) before surviving rows under early stop (LIMIT 1/K,
        // unannounced 1-row fetch, scalar subquery, ascending TIMESTAMP ON m.ts < b.ts), and verifies
        // in-place deferred-row draining across full scans, toTop(), regime shifts (k=1 -> k=100),
        // and mid-drain MemoryTracker headroom drops in both Light and Full-Fat modes.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3p_m (k INT, v INT)");
            execute("INSERT INTO p3p_m SELECT (1 + (x % 50))::INT, 50::INT FROM long_sequence(1_000)");

            // Both leading (FIFO) and trailing (LIFO) prefixes of P=4_096 suppressed rows (u=10)
            // surrounding 4_096 surviving rows (u=100), plus non-power-of-2 P=5_000.
            execute("CREATE TABLE p3p_b4096 (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_b4096
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 4_096 OR x > 8_192 THEN 10 ELSE 100 END
                    FROM long_sequence(12_288)
                    """);
            execute("CREATE TABLE p3p_b5000 (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_b5000
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 5_000 OR x > 9_096 THEN 10 ELSE 100 END
                    FROM long_sequence(14_096)
                    """);

            for (boolean isFullFat : new boolean[]{false, true}) {
                // 1) P=4_096 and P=5_000 with LIMIT 1, LIMIT 5, unannounced 1-row fetch, and scalar subquery:
                //    BASE pays 4_096 + 1_000 = 5_096 (P=4_096) / 6_000 (P=5_000); without work-bounded
                //    shrinking, HEAD paid ~4_100_096 (~800x). Work-bounded shrinking stays <= 2x BASE.
                final String lim1Sql4096 = "SELECT m.v, b.id FROM p3p_m m FULL JOIN p3p_b4096 b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k LIMIT 1";
                final String lim5Sql4096 = "SELECT m.v, b.id FROM p3p_m m FULL JOIN p3p_b4096 b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k LIMIT 5";
                final String lim1Sql5000 = "SELECT m.v, b.id FROM p3p_m m RIGHT JOIN p3p_b5000 b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k LIMIT 1";
                final String unannouncedSql = "SELECT m.v, b.id FROM p3p_m m FULL JOIN p3p_b4096 b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                final String scalarSql = "SELECT x FROM long_sequence(10_000) WHERE x = (SELECT b.id FROM p3p_m m FULL JOIN p3p_b4096 b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k LIMIT 1)";

                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    assertQuery(lim1Sql4096)
                            .noLeakCheck()
                            .noRandomAccess()
                            .fullFatJoins(isFullFat)
                            .withPlanContaining("impliedKey: true")
                            .returns("v\tid\nnull\t" + (isFullFat ? 4_097 : 8_192) + "\n");

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(lim1Sql4096, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? 4_097 : 8_192, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int lim1Evals = TestLatchedCounterFunctionFactory.getCount();
                    // BASE pays 4_096 + 1_000 = 5_096; work-bounded shrinking pays 9_191 (~1.8x BASE, vs ~4.1M unshrunk).
                    Assert.assertTrue("expected <= 11_000 ON evals for P=4_096 LIMIT 1, got " + lim1Evals
                            + " (fullFat=" + isFullFat + ")", lim1Evals <= 11_000);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(lim5Sql4096, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            final int expectedId = isFullFat ? (4_097 + count) : (8_192 - count);
                            Assert.assertEquals(expectedId, cursor.getRecord().getInt(1));
                            count++;
                        }
                        Assert.assertEquals(5, count);
                    }
                    final int lim5Evals = TestLatchedCounterFunctionFactory.getCount();
                    // BASE pays 4_096 + 5 * 1_000 = 9_096; work-bounded shrinking stays <= 20_000.
                    Assert.assertTrue("expected <= 20_000 ON evals for P=4_096 LIMIT 5, got " + lim5Evals
                            + " (fullFat=" + isFullFat + ")", lim5Evals <= 20_000);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(lim1Sql5000, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? 5_001 : 9_096, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int lim5000Evals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 12_500 ON evals for P=5_000 LIMIT 1, got " + lim5000Evals
                            + " (fullFat=" + isFullFat + ")", lim5000Evals <= 12_500);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(unannouncedSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? 4_097 : 8_192, cursor.getRecord().getInt(1));
                    }
                    final int early1Evals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 11_000 ON evals for unannounced 1-row stop, got " + early1Evals
                            + " (fullFat=" + isFullFat + ")", early1Evals <= 11_000);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(scalarSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? 4_097L : 8_192L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int scalarEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 11_000 ON evals for scalar subquery LIMIT 1, got " + scalarEvals
                            + " (fullFat=" + isFullFat + ")", scalarEvals <= 11_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                // 2) Full scan draining ALL 4_096 deferred rows + mid-drain toTop(): exact order and count.
                final String fullScanSql = "SELECT m.v, b.id FROM p3p_m m FULL JOIN p3p_b4096 b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(fullScanSql, isFullFat);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // Read first 3 rows (crosses deferred-drain boundary), then toTop() and drain all 4_096.
                    for (int i = 0; i < 3; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? (4_097 + i) : (8_192 - i), cursor.getRecord().getInt(1));
                    }
                    cursor.toTop();
                    int count = 0;
                    while (cursor.hasNext()) {
                        final int expectedId = isFullFat ? (4_097 + count) : (8_192 - count);
                        Assert.assertEquals(expectedId, cursor.getRecord().getInt(1));
                        count++;
                    }
                    Assert.assertEquals(4_096, count);
                    Assert.assertFalse(cursor.hasNext());
                }
            }

            // 3) Realistic ascending TIMESTAMP(ts) PARTITION BY DAY tables with ON m.ts < b.ts:
            //    newest 4_096 NULL-key slave rows match m[0] in Light LIFO before older survivors.
            execute("CREATE TABLE p3p_ts_m (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3p_ts_m
                    SELECT (1 + (x % 50))::INT,
                           ('2025-01-02T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                    FROM long_sequence(1_000)
                    """);
            execute("CREATE TABLE p3p_ts_b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3p_ts_b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 4_096
                                THEN ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                                ELSE ('2025-01-03T00:00:00.000000Z'::TIMESTAMP + (x - 4_097) * 1_000L)
                           END
                    FROM long_sequence(8_192)
                    """);
            TestLatchedCounterFunctionFactory.reset(null);
            try {
                final String tsSql = "SELECT m.ts, b.id FROM p3p_ts_m m FULL JOIN p3p_ts_b b ON test_latched_counter() AND m.ts < b.ts WHERE m.k = b.k LIMIT 1";
                try (RecordCursorFactory factory = compile(tsSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(4_096, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }
                final int tsEvals = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue("expected <= 11_000 ON evals for ascending TIMESTAMP ON m.ts < b.ts LIMIT 1, got " + tsEvals,
                        tsEvals <= 11_000);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }

            // 4) Regime shift: P1(512 @ k=1) -> P2(512 @ k=100) -> 512 survivors -> trailing suppressed.
            //    Verifies <= 2x ON evals on LIMIT 1 AND exact full-drain survivor emission (including
            //    overlapping deferred slice shifts in deferPhase3ExcessRows()).
            execute("CREATE TABLE p3p_k10_m (k INT, v INT)");
            execute("""
                    INSERT INTO p3p_k10_m
                    SELECT (1 + (x % 50))::INT,
                           CASE WHEN x < 100 THEN 5 ELSE 80 END
                    FROM long_sequence(1_000)
                    """);
            execute("CREATE TABLE p3p_shift_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_shift_b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 512 OR x > 2_048 THEN 1
                                WHEN x <= 1_024 OR x > 1_536 THEN 60
                                ELSE 100 END
                    FROM long_sequence(2_560)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    final String shiftSql = "SELECT m.v, b.id FROM p3p_k10_m m FULL JOIN p3p_shift_b b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k LIMIT 1";
                    try (RecordCursorFactory factory = compile(shiftSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(isFullFat ? 1_025 : 1_536, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int shiftEvals = TestLatchedCounterFunctionFactory.getCount();
                    // BASE pays 512*1 + 512*100 + 1_000 = 52_712; work-bounded shrinking stays <= 105_000 (< 2x).
                    Assert.assertTrue("expected <= 105_000 ON evals on k=1 -> k=100 regime shift, got " + shiftEvals
                            + " (fullFat=" + isFullFat + ")", shiftEvals <= 105_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                // Full drain on p3p_shift_b verifies zero dropped or duplicated survivors after shrinking.
                final String shiftFullSql = "SELECT count(b.id), min(b.id), max(b.id), sum(b.id) FROM p3p_k10_m m FULL JOIN p3p_shift_b b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(shiftFullSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .expectSize()
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                count\tmin\tmax\tsum
                                512\t1025\t1536\t655616
                                """);
            }

            // 4b) Overlapping deferred-slice shifts (deferFrom < dstLo < deferTo in deferPhase3ExcessRows):
            //     64 suppressed at k=1 followed by survivor id=65, 3 rows @ k=3, and 29 survivors;
            //     a later batch pops from the non-empty deferred slice and shrinks back into an
            //     overlapping prefix of the remaining deferred range, testing backward-copy order.
            execute("CREATE TABLE p3p_ovl_m (k INT, v INT)");
            execute("""
                    INSERT INTO p3p_ovl_m
                    SELECT (1 + (x % 5))::INT, CASE WHEN x <= 2 THEN 10 ELSE 50 END
                    FROM long_sequence(100)
                    """);
            execute("CREATE TABLE p3p_ovl_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_ovl_b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 64 THEN 5
                                WHEN x = 65 THEN 100
                                WHEN x <= 68 THEN 20
                                ELSE 100 END
                    FROM long_sequence(97)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                // ORDER BY id DESC in Light reverses LongChain LIFO so both modes walk ids 1..97 in exact order.
                final String ovlSql = isFullFat
                        ? "SELECT b.id FROM p3p_ovl_m m RIGHT JOIN p3p_ovl_b b ON m.v > b.u WHERE m.k = b.k"
                        : "SELECT b.id FROM p3p_ovl_m m RIGHT JOIN (SELECT * FROM p3p_ovl_b ORDER BY id DESC) b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(ovlSql, isFullFat);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int emitted = 0;
                    long sum = 0L;
                    int prevId = -1;
                    while (cursor.hasNext()) {
                        final int id = cursor.getRecord().getInt(0);
                        Assert.assertTrue("out-of-order/duplicated id=" + id + " after prev=" + prevId, id > prevId);
                        prevId = id;
                        sum += id;
                        emitted++;
                    }
                    // Surviving IDs: {65} U {69..97} = 30 rows, sum = 65 + 2_407 = 2_472.
                    Assert.assertEquals(30, emitted);
                    Assert.assertEquals(2_472L, sum);
                }
            }

            // 4c) Increasing suppression depths k_r = 5 * r (Full-Fat ascending ON m.ts >= b.ts and
            //     Light ORDER BY ts DESC): dividing suppressed cap by 2*lastMasterRows avoids cap=2
            //     lock-in, keeping ON evals ~1.00x BASE instead of 1.998x.
            execute("CREATE TABLE p3p_inc_m (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO p3p_inc_m SELECT (1 + (x % 50))::INT, (x * 1_000L)::TIMESTAMP FROM long_sequence(2_000)");
            execute("CREATE TABLE p3p_inc_b (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO p3p_inc_b SELECT NULL::INT, (x * 5_000L)::TIMESTAMP FROM long_sequence(400)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String incSql = isFullFat
                        ? "SELECT count() FROM p3p_inc_m m RIGHT JOIN p3p_inc_b b ON test_latched_counter() AND m.ts >= b.ts WHERE m.k = b.k"
                        : "SELECT count() FROM p3p_inc_m m RIGHT JOIN (SELECT * FROM p3p_inc_b ORDER BY ts DESC) b ON test_latched_counter() AND m.ts >= b.ts WHERE m.k = b.k";
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(incSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(0L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int incEvals = TestLatchedCounterFunctionFactory.getCount();
                    // BASE ON evals = sum_{r=1..400} 5*r = 401_000; lock-in was ~800_000 (2.00x).
                    Assert.assertTrue("expected <= 420_000 ON evals on increasing k_r=5*r (BASE 401_000), got "
                            + incEvals + " (fullFat=" + isFullFat + ")", incEvals <= 420_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }

            // 4d) Final-master-row no-shrink (P=4_096 k=1 + S=512 survivors, M=100) and unannounced
            //     early stop (P=4_096 k=20 + S=512 survivors, M=100, stop at E=28 and E=82):
            //     verifies 0 final-row waste (~1.00x) and strictly < 2.00x on unannounced early stop.
            execute("CREATE TABLE p3p_m100 (k INT, v INT)");
            execute("INSERT INTO p3p_m100 SELECT (1 + (x % 50))::INT, CASE WHEN x < 20 THEN 10 ELSE 50 END FROM long_sequence(100)");
            execute("CREATE TABLE p3p_b_fin (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_b_fin
                    SELECT x::INT, NULL::INT, CASE WHEN x <= 4_096 OR x > 4_608 THEN 5 ELSE 100 END
                    FROM long_sequence(8_704)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String finSql = "SELECT count(b.id) FROM p3p_m100 m RIGHT JOIN p3p_b_fin b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(finSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(512L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int finEvals = TestLatchedCounterFunctionFactory.getCount();
                    // BASE = 4_096*1 + 512*100 + 4_096*1 = 59_392; final-row shrink previously wasted +12_800.
                    Assert.assertTrue("expected no final-master-row shrink waste (<= 64_000 vs BASE 59_392), got "
                            + finEvals + " (fullFat=" + isFullFat + ")", finEvals <= 64_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
            execute("CREATE TABLE p3p_b_early (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_b_early
                    SELECT x::INT, NULL::INT, CASE WHEN x <= 4_096 OR x > 4_608 THEN 20 ELSE 100 END
                    FROM long_sequence(8_704)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String earlySql = "SELECT b.id FROM p3p_m100 m RIGHT JOIN p3p_b_early b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                for (int stopAt : new int[]{28, 82}) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        try (RecordCursorFactory factory = compile(earlySql, isFullFat);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int i = 0; i < stopAt; i++) {
                                Assert.assertTrue(cursor.hasNext());
                            }
                        }
                        final int earlyEvals = TestLatchedCounterFunctionFactory.getCount();
                        final long baseEvals = 4_096L * 20L + stopAt * 100L;
                        Assert.assertTrue("expected < 2x BASE ON evals at unannounced stop E=" + stopAt
                                        + " (evals=" + earlyEvals + ", base=" + baseEvals + ", fullFat=" + isFullFat + ")",
                                earlyEvals < baseEvals * 2L);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }

            // 4e) Dyadic elimination staircase after a suppressed prefix (P=1_064 @ k=1 fills Batches
            //     1..16 exactly -> spareOverhead=1_064, Batch 17 rowCap=533 collects row 1_065 survivor
            //     + 512 rows eliminating in halves at m = 1, 2, 4, ..., 512): tracking cumulative
            //     batchExcessWork defers at m=5 (3_153 evals < 2x BASE 4_258), whereas per-row
            //     excess * (m + 1) <= spareOverhead never defers and runs 4_945 evals (> 4_258).
            execute("CREATE TABLE p3p_harm_m (k INT, v INT)");
            execute("INSERT INTO p3p_harm_m SELECT (1 + (x % 50))::INT, x::INT FROM long_sequence(1_065)");
            execute("CREATE TABLE p3p_harm_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_harm_b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 1_064 THEN 0
                                WHEN x = 1_065 THEN 999_999
                                WHEN x <= 1_321 THEN 0
                                WHEN x <= 1_449 THEN 1
                                WHEN x <= 1_513 THEN 3
                                WHEN x <= 1_545 THEN 7
                                WHEN x <= 1_561 THEN 15
                                WHEN x <= 1_569 THEN 31
                                WHEN x <= 1_573 THEN 63
                                WHEN x <= 1_575 THEN 127
                                WHEN x = 1_576 THEN 255
                                ELSE 511 END
                    FROM long_sequence(1_577)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String harmBase = isFullFat
                        ? "SELECT b.id FROM p3p_harm_m m RIGHT JOIN p3p_harm_b b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k"
                        : "SELECT b.id FROM p3p_harm_m m RIGHT JOIN (SELECT * FROM p3p_harm_b ORDER BY id DESC) b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                for (String suffix : new String[]{" LIMIT 1", ""}) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        try (RecordCursorFactory factory = compile(harmBase + suffix, isFullFat);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1_065, cursor.getRecord().getInt(0));
                        }
                        final int harmEvals = TestLatchedCounterFunctionFactory.getCount();
                        // BASE = 1_064*1 + 1_065 = 2_129; cumulative batchExcessWork defers at 3_153 (< 4_258),
                        // while per-row excess*(m+1) never defers and runs 4_945 (> 4_258).
                        final long baseEvals = 1_064L + 1_065L;
                        Assert.assertTrue("expected < 2x BASE ON evals on dyadic staircase (evals="
                                + harmEvals + ", base=" + baseEvals + ", fullFat=" + isFullFat
                                + ", suffix='" + suffix + "')", harmEvals < baseEvals * 2L);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }

            // 4f) Final deferred row matched inside resolvePhase3SingleRow() reconciles
            //     phase3DeferredBaseWork back into phase3BaseWorkDone so trailing batches recover
            //     rowCap > 1 instead of staying pinned at single-row scans.
            //     Prefix of 61 rows @ k=1 reaches Batch 10 (cap=31): row 62 matches at m=12 (v=30),
            //     rows 63..91 (29 rows) match at m=2 (v=20 -> batchMultiEliminatedWork = 58), and
            //     row 92 (u=35) defers before m=4. Batch 11 pops row 92 alone (rowCap=1) into
            //     resolvePhase3SingleRow(), matches at m=50, and reconciles +58 work so the 8
            //     trailing rows (93..100) batch cleanly instead of running single-row scans.
            execute("CREATE TABLE p3p_defmatch_m (k INT, v INT)");
            execute("""
                    INSERT INTO p3p_defmatch_m
                    SELECT (1 + (x % 50))::INT,
                           CASE WHEN x = 1 THEN 10
                                WHEN x < 12 THEN 20
                                WHEN x < 50 THEN 30
                                ELSE 50 END
                    FROM long_sequence(100)
                    """);
            execute("CREATE TABLE p3p_defmatch_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_defmatch_b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 61 THEN 5
                                WHEN x = 62 THEN 25
                                WHEN x <= 91 THEN 15
                                ELSE 35 END
                    FROM long_sequence(100)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String defMatchSql = isFullFat
                        ? "SELECT count(b.id) FROM (SELECT * FROM p3p_defmatch_m WHERE test_latched_counter()) m RIGHT JOIN p3p_defmatch_b b ON m.v > b.u WHERE m.k = b.k"
                        : "SELECT count(b.id) FROM (SELECT * FROM p3p_defmatch_m WHERE test_latched_counter()) m RIGHT JOIN (SELECT * FROM p3p_defmatch_b ORDER BY id DESC) b ON m.v > b.u WHERE m.k = b.k";
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(defMatchSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(0L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    // AsyncFiltered master scans 100 rows per rewind: Phase 2 (1) + 9 prefix batches +
                    // Batch 10 (1) + Batch 11 single-row deferred match (1) + reconciled trailing 8 rows
                    // (3 batches: cap 2, 3, 3) = 15 scans = 1_500 master filter evals. Without
                    // phase3DeferredBaseWork reconciliation, trailing batches stay pinned at cap=1 (>= 1_600).
                    final int defMatchMasterRows = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected reconciled batch-cap recovery on trailing rows (<= 1_500 master evals vs >= 1_600 unreconciled), got "
                            + defMatchMasterRows + " (fullFat=" + isFullFat + ")", defMatchMasterRows <= 1_500);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }

            // 4g) Deferred-slice exhaustion at batchSize == 2 < rowCap == 4 followed by appending
            //     fresh non-deferred rows into phase3Batch: exercises phase3Batch.setPos(batchSize)
            //     so new rows write at index 2 rather than past the stale deferred high-water mark.
            execute("CREATE TABLE p3p_setpos_m (k INT, v INT)");
            execute("""
                    INSERT INTO p3p_setpos_m
                    SELECT (1 + (x % 50))::INT, CASE WHEN x = 1 THEN 10 ELSE 20 END
                    FROM long_sequence(50)
                    """);
            execute("CREATE TABLE p3p_setpos_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3p_setpos_b
                    SELECT x::INT, NULL::INT,
                           CASE WHEN x <= 61 THEN 5
                                WHEN x = 62 THEN 100
                                WHEN x <= 88 THEN 15
                                ELSE 100 END
                    FROM long_sequence(94)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String setPosSql = isFullFat
                        ? "SELECT b.id FROM p3p_setpos_m m RIGHT JOIN p3p_setpos_b b ON m.v > b.u WHERE m.k = b.k"
                        : "SELECT b.id FROM p3p_setpos_m m RIGHT JOIN (SELECT * FROM p3p_setpos_b ORDER BY id DESC) b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(setPosSql)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .noRandomAccess()
                        .returns("""
                                id
                                62
                                89
                                90
                                91
                                92
                                93
                                94
                                """);
            }

            // 5) Mid-deferred-drain MemoryTracker headroom drop + NULL-key master row skip counter check:
            //    verifies (a) NULL-key master row is skipped (0 extra ON evals in both multi-row and
            //    hi==1 tail loops), (b) phase3Batch closes immediately upon exhausting deferred rows
            //    while suppressed rows remain ahead of EOF, and (c) zero lost rows under both <512B
            //    and intermediate shrink headroom drops.
            final long savedQueryMemLimit = configuration.getQueryMemoryLimitBytes();
            try {
                executeWithoutQueryMemoryLimit("CREATE TABLE p3p_mem_m (k INT, v INT)");
                // Include a NULL-key master row at row 2 (v=5) so both the multi-row loop and the
                // hi==1 single-recordAt tail loop skip NULL-key master rows without evaluating ON.
                executeWithoutQueryMemoryLimit("""
                        INSERT INTO p3p_mem_m
                        SELECT CASE WHEN x = 2 THEN NULL::INT ELSE (1 + (x % 50))::INT END,
                               CASE WHEN x = 2 THEN 5::INT ELSE 50::INT END
                        FROM long_sequence(1_001)
                        """);
                executeWithoutQueryMemoryLimit("CREATE TABLE p3p_mem_b (id INT, k INT, u INT)");
                executeWithoutQueryMemoryLimit("""
                        INSERT INTO p3p_mem_b
                        SELECT x::INT, NULL::INT,
                               CASE WHEN x <= 256 OR x > 512 THEN 10 ELSE 100 END
                        FROM long_sequence(768)
                        """);
                final String memSql = "SELECT m.v, b.id FROM p3p_mem_m m RIGHT JOIN p3p_mem_b b ON m.v > b.u WHERE m.k = b.k";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    for (long extraLimit : new long[]{128L, 12_288L}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024L * 1024L);
                        try (RecordCursorFactory factory = compile(memSql, isFullFat);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            // Batch 13 shrinks after the suppressed prefix, deferring 57 survivors into phase3Batch.
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(isFullFat ? 257 : 512, cursor.getRecord().getInt(1));
                            final long usedWithDeferred = tracker.getUsed();
                            // Drop headroom while deferred rows still live inside phase3Batch
                            // (128B -> allowedBytes < 512B; 12_288B -> 512B <= allowedBytes < existingBytes).
                            Unsafe.putLongVolatile(
                                    tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET,
                                    usedWithDeferred + extraLimit
                            );
                            int count = 1;
                            boolean isFreedOnLastDeferred = false;
                            while (count < 256 && cursor.hasNext()) {
                                final int expectedId = isFullFat ? (257 + count) : (512 - count);
                                Assert.assertEquals(expectedId, cursor.getRecord().getInt(1));
                                count++;
                                // Batch 13 collects 47 prefix + 58 survivors, emits row 1, and defers
                                // 57 rows; under extraLimit=128B (batchSize==1), row 58 empties the
                                // deferred slice and must close phase3Batch immediately on that row.
                                if (extraLimit == 128L && count == 58) {
                                    isFreedOnLastDeferred = tracker.getUsed() <= usedWithDeferred - 512L;
                                }
                            }
                            Assert.assertEquals(256, count);
                            if (extraLimit == 128L) {
                                Assert.assertTrue("expected phase3Batch freed immediately on exact deferred-drain row 58 (used="
                                                + tracker.getUsed() + " vs " + usedWithDeferred + ")",
                                        isFreedOnLastDeferred);
                            }
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertTrue("expected phase3Batch freed after deferred drain (used="
                                            + tracker.getUsed() + " vs " + usedWithDeferred + ", extraLimit=" + extraLimit + ")",
                                    tracker.getUsed() <= usedWithDeferred - 512L);
                        }
                    }
                }

                // Exact ON-eval count with a NULL-key master row in Phase 3: removing the
                // isNullKey() skip in either the multi-row loop or the hi==1 tail loop evaluates
                // ON against the NULL-key master row (row 2) and exceeds the exact non-NULL count.
                executeWithoutQueryMemoryLimit("CREATE TABLE p3p_nullm (k INT, v INT)");
                executeWithoutQueryMemoryLimit("INSERT INTO p3p_nullm VALUES (1, 50), (NULL, 5), (2, 50), (3, 50), (4, 50)");
                executeWithoutQueryMemoryLimit("CREATE TABLE p3p_nullb (id INT, k INT, u INT)");
                executeWithoutQueryMemoryLimit("""
                        INSERT INTO p3p_nullb
                        SELECT x::INT, NULL::INT, CASE WHEN x <= 4 OR x > 8 THEN 10 ELSE 100 END
                        FROM long_sequence(12)
                        """);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String nullMasterSql = "SELECT count(b.id) FROM p3p_nullm m RIGHT JOIN p3p_nullb b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        try (RecordCursorFactory factory = compile(nullMasterSql, isFullFat);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(4L, cursor.getRecord().getLong(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        // Phase 2 tests the 1 NULL master row against all 12 NULL slave rows = 12 evals.
                        // Phase 3 scans only the 4 non-NULL master rows (skipping NULL master row 2):
                        // 8 suppressed @ k=1 (8 evals) + 4 survivors @ M=4 (16 evals) + 2 deferred at m=2
                        // (4 evals) = 40 total; omitting isNullKey() skip in either loop exceeds 40.
                        final int evals = TestLatchedCounterFunctionFactory.getCount();
                        Assert.assertTrue("expected <= 40 ON evals (NULL master row skipped in Phase 3), got "
                                + evals + " (fullFat=" + isFullFat + ")", evals <= 40);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedQueryMemLimit);
            }

            // 6) Deferred-row drain across multi-partition Parquet batches: Day 3 holds 61 suppressed
            //    rows + 4 survivors and Days 0..2 hold 4 survivors each (~18KB/partition under 64KB
            //    budget). Batch 10 co-batches warm Day 3 + Day 2, defers survivors spanning both
            //    partitions, and drains them cleanly before collecting Days 1 and 0.
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                execute("CREATE TABLE p3p_pq_b (id INT, k INT, u INT, p1 LONG, p2 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int d = 0; d < 4; d++) {
                    final int nullCount = d == 3 ? 65 : 4;
                    execute("INSERT INTO p3p_pq_b "
                            + "SELECT (" + (d * 1_000) + " + x)::INT, "
                            + "CASE WHEN x <= " + nullCount + " THEN NULL::INT ELSE 99::INT END, "
                            + "CASE WHEN x <= 4 THEN 100 ELSE 5 END, "
                            + "x, x * 2, "
                            + "('2025-01-01T00:00:00.000000Z'::TIMESTAMP + " + (d * 86_400_000_000L) + "L + (x - 1) * 1_000L) "
                            + "FROM long_sequence(500)");
                }
                drainWalQueue();
                execute("ALTER TABLE p3p_pq_b CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                assertQuery("SELECT count(b.id), sum(b.id) FROM p3p_m100 m RIGHT JOIN p3p_pq_b b ON m.v > b.u WHERE m.k = b.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tsum
                                16\t24040
                                """);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }
        });
    }

    @Test
    public void testPhase3VolatileOnFilterNoDeferralReEvaluation() throws Exception {
        // Volatile ON predicates, unstable master/slave subqueries (systimestamp(), sysdate(),
        // rnd_boolean()), and non-deterministic functions (timestamp_shuffle(), list(), rnd_bin())
        // must stay single-row in Phase 3: zero pair re-evaluations, exact row parity with BASE,
        // and no batched ON-eval blowup under LIMIT 1 after a suppressed prefix.
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            final long oneMinMicros = 60_000_000L;
            final long oldTs = baseMicros - oneMinMicros - 1_000_000L;
            final long crossTs = (baseMicros - oneMinMicros) + 24_500L;
            execute("CREATE TABLE p3v_a (id INT, k INT)");
            execute("INSERT INTO p3v_a SELECT (x - 1)::INT, x::INT FROM long_sequence(10)");
            execute("CREATE TABLE p3v_b (id INT, k INT, ts TIMESTAMP)");
            execute("INSERT INTO p3v_b VALUES "
                    + "(0, null, " + oldTs + "::TIMESTAMP), "
                    + "(1, null, " + oldTs + "::TIMESTAMP), "
                    + "(2, null, " + crossTs + "::TIMESTAMP), "
                    + "(3, null, " + crossTs + "::TIMESTAMP), "
                    + "(4, null, " + oldTs + "::TIMESTAMP), "
                    + "(5, null, " + oldTs + "::TIMESTAMP)");

            final AtomicLong clockCalls = new AtomicLong();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public long getMicrosecondTimestamp() {
                    return baseMicros + clockCalls.incrementAndGet() * 1_000L;
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String modeSuffix = isFullFat ? "" : " Light";
                    for (String joinWord : new String[]{"RIGHT", "FULL"}) {
                        final String expectedPlan = joinWord.equals("RIGHT")
                                ? "Hash Right Outer Join" + modeSuffix
                                : "Hash Full Outer Join" + modeSuffix;
                        // 1) Direct systimestamp() in ON (24 calls, 2 surviving rows).
                        final String tsSql = "SELECT a.id aid, b.id bid FROM p3v_a a " + joinWord + " JOIN p3v_b b "
                                + "ON b.ts < dateadd('m', -1, systimestamp()) WHERE a.k = b.k ORDER BY 1, 2";
                        assertQueryWithEvalCount(tsSql, isFullFat, ctx, expectedPlan, clockCalls, 24L, """
                                aid\tbid
                                null\t2
                                null\t3
                                """);
                        // 2) Master subquery projecting systimestamp() (without and with LIMIT 100):
                        //    masterFactory.isStableAcrossRewinds() == false keeps Phase 3 single-row.
                        final String masterSubSql = "SELECT a.id aid, b.id bid "
                                + "FROM (SELECT id, k, dateadd('m', -1, systimestamp()) AS cutoff FROM p3v_a) a "
                                + joinWord + " JOIN p3v_b b ON b.ts < a.cutoff WHERE a.k = b.k ORDER BY 1, 2";
                        assertQueryWithEvalCount(masterSubSql, isFullFat, ctx, expectedPlan, clockCalls, 24L, """
                                aid\tbid
                                null\t2
                                null\t3
                                """);
                        final String masterLimSubSql = "SELECT a.id aid, b.id bid "
                                + "FROM (SELECT id, k, systimestamp() AS mts FROM p3v_a LIMIT 100) a "
                                + joinWord + " JOIN p3v_b b ON b.ts < dateadd('m', -1, a.mts) WHERE a.k = b.k ORDER BY 1, 2";
                        assertQueryWithEvalCount(masterLimSubSql, isFullFat, ctx, expectedPlan, clockCalls, 24L, """
                                aid\tbid
                                null\t2
                                null\t3
                                """);
                        // 3) Slave subquery projecting systimestamp() in Light mode (non-materialized slave):
                        //    slaveFactory.isStableAcrossRewinds() == false keeps Phase 3 single-row.
                        if (!isFullFat) {
                            final String slaveSubSql = "SELECT a.id aid, b.id bid "
                                    + "FROM p3v_a a " + joinWord + " JOIN (SELECT id, k, ts, systimestamp() AS sts FROM p3v_b LIMIT 100) b "
                                    + "ON a.id + b.id >= 0 AND b.ts < dateadd('m', -1, b.sts) WHERE a.k = b.k ORDER BY 1, 2";
                            assertQueryWithEvalCount(slaveSubSql, false, ctx, expectedPlan, clockCalls, 24L, """
                                    aid\tbid
                                    null\t2
                                    null\t3
                                    """);
                        }
                    }
                }
            }

            // 4) Direct sysdate(), rnd_boolean(), master-subquery memoized rnd_boolean(),
            //    timestamp_shuffle(), list(), and rnd_bin(lo < hi) must all execute single-row
            //    with zero pair re-evaluations and zero dropped rows.
            execute("CREATE TABLE p3v_ra (id INT, k INT)");
            execute("INSERT INTO p3v_ra SELECT (x - 1)::INT, x::INT FROM long_sequence(10)");
            execute("CREATE TABLE p3v_rb (id INT, k INT)");
            execute("INSERT INTO p3v_rb SELECT (x - 1)::INT, NULL::INT FROM long_sequence(64)");
            final AtomicLong rndCalls = new AtomicLong();
            final AtomicLong posLongCalls = new AtomicLong();
            final AtomicLong posIntCalls = new AtomicLong();
            final Rnd countingRnd = new Rnd(123_456_789L, 987_654_321L) {
                @Override
                public boolean nextBoolean() {
                    rndCalls.incrementAndGet();
                    return super.nextBoolean();
                }

                @Override
                public int nextPositiveInt() {
                    posIntCalls.incrementAndGet();
                    return super.nextPositiveInt();
                }

                @Override
                public long nextPositiveLong() {
                    posLongCalls.incrementAndGet();
                    return super.nextPositiveLong();
                }
            };
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, countingRnd);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    for (String joinWord : new String[]{"RIGHT", "FULL"}) {
                        // Direct rnd_boolean() in ON: exact 32 draws.
                        final String rndSql = "SELECT count() FROM p3v_ra a " + joinWord + " JOIN p3v_rb b "
                                + "ON (a.id = 0 AND (b.id < 16 OR b.id >= 48)) OR (a.id = 0 AND rnd_boolean()) "
                                + "WHERE a.k = b.k";
                        countingRnd.reset(123_456_789L, 987_654_321L);
                        rndCalls.set(0L);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            compiler.setFullFatJoins(isFullFat);
                            try (RecordCursorFactory factory = select(compiler, rndSql, ctx);
                                 RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertTrue(cursor.getRecord().getLong(0) > 0L);
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        Assert.assertEquals("expected exact 32 rnd_boolean() calls for "
                                + joinWord + " (fullFat=" + isFullFat + ")", 32L, rndCalls.get());

                        // Master subquery projecting memoized rnd_boolean(): single-row Phase 3
                        // preserves exact 1 draw per slave row (64 draws, no batch draw-sharing).
                        final String masterRndSql = "SELECT count() FROM (SELECT id, k, rnd_boolean() AS rb FROM p3v_ra) a "
                                + joinWord + " JOIN p3v_rb b ON a.id = 0 AND b.id >= 0 AND a.rb WHERE a.k = b.k";
                        countingRnd.reset(123_456_789L, 987_654_321L);
                        rndCalls.set(0L);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            compiler.setFullFatJoins(isFullFat);
                            try (RecordCursorFactory factory = select(compiler, masterRndSql, ctx);
                                 RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertTrue(cursor.getRecord().getLong(0) > 0L);
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        Assert.assertEquals("expected exact 64 master-subquery rnd_boolean() calls for "
                                + joinWord + " (fullFat=" + isFullFat + ")", 64L, rndCalls.get());
                    }
                }

                // Deterministic list() (4 suppressed + 4 candidates -> 5th slot 'hit' unreachable)
                // plus timestamp_shuffle() and rnd_bin(1, 10, 1) exact single-eval counts.
                execute("CREATE TABLE p3v_list_b (id INT, k INT, s STRING, ts TIMESTAMP)");
                execute("""
                        INSERT INTO p3v_list_b
                        SELECT (x - 1)::INT, NULL::INT, 'hit', '2020-01-01T12:00:00.000000Z'::TIMESTAMP
                        FROM long_sequence(8)
                        """);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    for (String joinWord : new String[]{"RIGHT", "FULL"}) {
                        final String listSql = "SELECT b.id FROM p3v_ra a " + joinWord + " JOIN p3v_list_b b "
                                + "ON a.id = 0 AND (b.id < 4 OR b.s = list('miss', 'miss', 'miss', 'miss', 'hit')) "
                                + "WHERE a.k = b.k ORDER BY 1";
                        assertQuery(listSql)
                                .noLeakCheck()
                                .fullFatJoins(isFullFat)
                                .returns("""
                                        id
                                        4
                                        5
                                        6
                                        7
                                        """);

                        final String shuffleSql = "SELECT count() FROM p3v_ra a " + joinWord + " JOIN p3v_list_b b "
                                + "ON a.id = 0 AND (b.id < 4 OR b.ts < timestamp_shuffle('2020-01-01T00:00:00.000000Z'::TIMESTAMP, '2020-01-02T00:00:00.000000Z'::TIMESTAMP)) "
                                + "WHERE a.k = b.k";
                        countingRnd.reset(123_456_789L, 987_654_321L);
                        posLongCalls.set(0L);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            compiler.setFullFatJoins(isFullFat);
                            try (RecordCursorFactory factory = select(compiler, shuffleSql, ctx);
                                 RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        Assert.assertEquals("expected exact 4 timestamp_shuffle() calls for "
                                + joinWord + " (fullFat=" + isFullFat + ")", 4L, posLongCalls.get());

                        final String rndBinSql = "SELECT count() FROM p3v_ra a " + joinWord + " JOIN p3v_list_b b "
                                + "ON a.id = 0 AND (b.id < 4 OR rnd_bin(1, 10, 1) IS NULL) "
                                + "WHERE a.k = b.k";
                        countingRnd.reset(123_456_789L, 987_654_321L);
                        posIntCalls.set(0L);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            compiler.setFullFatJoins(isFullFat);
                            try (RecordCursorFactory factory = select(compiler, rndBinSql, ctx);
                                 RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        Assert.assertEquals("expected exact 4 rnd_bin(1,10,1) calls for "
                                + joinWord + " (fullFat=" + isFullFat + ")", 4L, posIntCalls.get());
                    }
                }
            }

            // 5) Volatile ON predicate (systimestamp() / sysdate()) + suppressed prefix + LIMIT 1:
            //    staying single-row avoids ramping up to 4_096 survivors and scanning M rows across
            //    all 4_096 before emitting row 1.
            execute("CREATE TABLE p3v_lim_m (k INT, v INT)");
            execute("INSERT INTO p3v_lim_m SELECT (1 + (x % 50))::INT, 10::INT FROM long_sequence(500)");
            execute("CREATE TABLE p3v_lim_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3v_lim_b
                    SELECT x::INT, NULL::INT, CASE WHEN x <= 512 OR x > 640 THEN 5 ELSE 100 END
                    FROM long_sequence(1_152)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String volatilePred : new String[]{"systimestamp() > 0", "sysdate() > 0"}) {
                    final String volLimSql = "SELECT m.v, b.id FROM p3v_lim_m m RIGHT JOIN p3v_lim_b b "
                            + "ON test_latched_counter() AND m.v > b.u AND " + volatilePred + " WHERE m.k = b.k LIMIT 1";
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        try (RecordCursorFactory factory = compile(volLimSql, isFullFat);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(isFullFat ? 513 : 640, cursor.getRecord().getInt(1));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        final int evals = TestLatchedCounterFunctionFactory.getCount();
                        // Exact single-row BASE evals: 512*1 + 1*500 = 1_012 (batched without shrink was > 60_000).
                        Assert.assertEquals("expected exact single-row ON evals (1_012) for volatile LIMIT 1 ("
                                + volatilePred + ", fullFat=" + isFullFat + ")", 1_012, evals);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
            // 6) Rewind-stable D4 triggers (read_parquet() serial & parallel, SAMPLE BY, ASOF JOIN,
            //    EncodedSortLight + Limit) MUST still batch Phase 3 while read_parquet() keeps
            //    isStableWithinExecution() == false; wrapping a volatile projection inside those
            //    operators MUST stay single-row with exact clock-call parity.
            execute("CREATE TABLE p3v_ts_m (id INT, k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3v_ts_m
                    SELECT x::INT, (1 + (x % 5))::INT, 10::INT,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 60_000_000L)
                    FROM long_sequence(40)
                    """);
            execute("CREATE TABLE p3v_ts_r (r INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3v_ts_r
                    SELECT x::INT, ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 60_000_000L)
                    FROM long_sequence(40)
                    """);
            execute("CREATE TABLE p3v_batch_b (id INT, k INT, u INT)");
            execute("INSERT INTO p3v_batch_b SELECT x::INT, NULL::INT, 100::INT FROM long_sequence(256)");

            final String savedInputRoot = inputRoot;
            final boolean isParallelReadParquetSaved = sqlExecutionContext.isParallelReadParquetEnabled();
            inputRoot = root;
            try (Path pqPath = new Path();
                 PartitionDescriptor descriptor = new PartitionDescriptor();
                 TableReader reader = engine.getReader("p3v_ts_m")) {
                pqPath.of(root).concat("p3v_ts_m.parquet");
                PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                PartitionEncoder.encode(descriptor, pqPath);
                final String pqExpr = "read_parquet('p3v_ts_m.parquet')";

                for (boolean isParallelPq : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelReadParquetEnabled(isParallelPq);
                    try (RecordCursorFactory pqFactory = compile("SELECT * FROM " + pqExpr, false)) {
                        if (!isParallelPq) {
                            assertPlanContains(pqFactory, "parquet file sequential scan");
                        }
                        Assert.assertFalse("read_parquet() must remain isStableWithinExecution() == false",
                                pqFactory.isStableWithinExecution());
                        Assert.assertTrue("read_parquet() must be isStableAcrossRewinds() == true (parallel=" + isParallelPq + ")",
                                pqFactory.isStableAcrossRewinds());
                    }
                    final String pqJoinSql = "SELECT count(b.id) FROM "
                            + "(SELECT id, k, v FROM " + pqExpr + " WHERE test_latched_counter() AND v >= 0) m "
                            + "RIGHT JOIN p3v_batch_b b ON m.v > b.u WHERE m.k = b.k";
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        try (RecordCursorFactory factory = compile(pqJoinSql, false);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(256L, cursor.getRecord().getLong(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        // Single-row Phase 3 would scan 40 * (1 + 256) = 10_280 rows; batched scans 1 + 9 passes = 400 rows.
                        final int pqMasterEvals = TestLatchedCounterFunctionFactory.getCount();
                        Assert.assertEquals("expected exact batched Phase 3 master evals over read_parquet(parallel=" + isParallelPq + ")",
                                400, pqMasterEvals);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }

                // SAMPLE BY, ASOF JOIN, and Limit(EncodedSortLight) as masters must all batch Phase 3.
                final String[] batchedMasters = {
                        "SELECT ts, k, max(v) v FROM (SELECT k, v, ts FROM p3v_ts_m WHERE test_latched_counter()) SAMPLE BY 1m",
                        "SELECT a.k, a.v, a.ts FROM (SELECT k, v, ts FROM p3v_ts_m WHERE test_latched_counter()) a ASOF JOIN p3v_ts_r r",
                        "SELECT id, k, v FROM (SELECT id, k, v FROM p3v_ts_m WHERE test_latched_counter() ORDER BY id DESC) LIMIT 100",
                };
                for (String masterSql : batchedMasters) {
                    try (RecordCursorFactory mFactory = compile(masterSql, false)) {
                        Assert.assertTrue("expected isStableAcrossRewinds() == true for: " + masterSql,
                                mFactory.isStableAcrossRewinds());
                    }
                    final String joinSql = "SELECT count(b.id) FROM (" + masterSql + ") m "
                            + "RIGHT JOIN (SELECT * FROM p3v_batch_b ORDER BY id DESC) b ON m.v > b.u WHERE m.k = b.k";
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        try (RecordCursorFactory factory = compile(joinSql, false)) {
                            assertPlanContains(factory, "Hash Right Outer Join Light");
                            assertPlanContains(factory, "impliedKey: true");
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(256L, cursor.getRecord().getLong(0));
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        final int evals = TestLatchedCounterFunctionFactory.getCount();
                        Assert.assertTrue("expected batched Phase 3 (<= 440 master evals vs 10_280 single-row), got "
                                + evals + " for: " + masterSql, evals <= 440);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }

                // ConditionalScanFilterRecordCursorFactory over read_parquet(): isStableWithinExecution()
                // is false (non-stable base), while isStableAcrossRewinds() must return true.
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                try (RecordCursorFactory f = compile(
                        "SELECT a.k, b.id FROM " + pqExpr + " a RIGHT JOIN p3v_batch_b b ON a.k = b.k WHERE a.k = $1", false)) {
                    assertPlanContains(f, "Conditional Filter");
                    Assert.assertFalse(f.isStableWithinExecution());
                    Assert.assertTrue(f.isStableAcrossRewinds());
                } finally {
                    bindVariableService.clear();
                }
            } finally {
                inputRoot = savedInputRoot;
                sqlExecutionContext.setParallelReadParquetEnabled(isParallelReadParquetSaved);
            }

            // Representative factory-tree matrix covering isStableAcrossRewinds() across GROUP BY,
            // SAMPLE BY, DISTINCT, COUNT, ORDER BY, joins, indexed symbol filters, views, and UNION.
            execute("CREATE TABLE p3v_sym (s SYMBOL INDEX, k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3v_sym
                    SELECT CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END, x::INT, x::DOUBLE,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 60_000_000L)
                    FROM long_sequence(20)
                    """);
            execute("CREATE VIEW p3v_view AS SELECT id, k, v FROM p3v_ts_m");
            final String[] stableFactories = {
                    "SELECT count() FROM p3v_ts_m",
                    "SELECT sum(v) FROM p3v_sym",
                    "SELECT k, sum(v) FROM p3v_sym GROUP BY k",
                    "SELECT k, s, count() FROM p3v_sym GROUP BY GROUPING SETS ((k), (s))",
                    "SELECT ts, k, sum(v) FROM p3v_sym GROUP BY ts, k",
                    "SELECT DISTINCT k FROM p3v_ts_m",
                    "SELECT ts, first(v) FROM p3v_sym WHERE s = 'a' SAMPLE BY 2m",
                    "SELECT ts, max(v) FROM p3v_sym SAMPLE BY 2m FILL(NULL)",
                    "SELECT ts, avg(v) FROM p3v_sym SAMPLE BY 2m FILL(LINEAR)",
                    "SELECT a.k, a.v FROM p3v_sym a ASOF JOIN (SELECT s, ts FROM p3v_sym WHERE v > 5) r ON (s)",
                    "SELECT a.k, a.v FROM p3v_sym a ASOF JOIN (SELECT ts FROM p3v_sym WHERE v > 5) r",
                    "SELECT a.k, b.id FROM p3v_ts_m a FULL JOIN p3v_batch_b b ON a.v > b.u",
                    "SELECT * FROM (SELECT k, count() c FROM p3v_ts_m GROUP BY k) ORDER BY c DESC",
                    "SELECT * FROM p3v_sym WHERE s IN ('a', 'b')",
                    "SELECT * FROM p3v_sym WHERE s NOT IN ('z')",
                    "SELECT * FROM (SELECT * FROM p3v_ts_m LIMIT 10) LATEST ON ts PARTITION BY k",
                    "SELECT k, sum(v) OVER (ORDER BY v) FROM (SELECT k, v FROM p3v_ts_m LIMIT 10)",
                    "SELECT id, k, ts FROM p3v_ts_m UNION ALL SELECT id, k, ts FROM p3v_ts_m ORDER BY ts",
                    "SELECT * FROM p3v_view",
                    "SELECT * FROM p3v_ts_m WHERE (SELECT max(id) FROM p3v_batch_b) > 0",
                    "SELECT * FROM (SELECT ts, k, max(v) v FROM p3v_sym GROUP BY ts, k) LATEST ON ts PARTITION BY k",
                    "SELECT ts, first(v) FROM p3v_sym SAMPLE BY 2m",
                    "SELECT DISTINCT k FROM (SELECT k FROM p3v_ts_m UNION ALL SELECT k FROM p3v_ts_m)",
                    "SELECT * FROM (SELECT k, v FROM p3v_ts_m UNION ALL SELECT k, v FROM p3v_ts_m) ORDER BY v",
                    "SELECT k, sum(v) OVER (ORDER BY v) FROM (SELECT k, v FROM p3v_ts_m UNION ALL SELECT k, v FROM p3v_ts_m)",
                    "SELECT * FROM p3v_sym WHERE now() > 0",
                    "SELECT * FROM p3v_sym WHERE s = 'a' AND v > 0",
            };
            for (String sql : stableFactories) {
                try (RecordCursorFactory f = compile(sql, false)) {
                    Assert.assertTrue("expected isStableAcrossRewinds() == true for: " + sql, f.isStableAcrossRewinds());
                }
            }
            // Exercise DistinctRecordCursorFactory, SampleByFirstLastRecordCursorFactory, and
            // ConditionalScanFilterRecordCursorFactory overrides with verified compiled plan types.
            try (RecordCursorFactory f = compile("SELECT DISTINCT sum(v) FROM p3v_sym GROUP BY k", false)) {
                assertPlanContains(f, "Distinct");
                Assert.assertTrue(f.isStableAcrossRewinds());
            }
            try (RecordCursorFactory f = compile("SELECT DISTINCT sum(rnd_double()) FROM p3v_sym GROUP BY k", false)) {
                assertPlanContains(f, "Distinct");
                Assert.assertFalse(f.isStableAcrossRewinds());
            }
            try (RecordCursorFactory f = compile("SELECT ts, first(v) f, last(v) l FROM p3v_sym WHERE s = 'a' SAMPLE BY (1+0) m ALIGN TO CALENDAR", false)) {
                assertPlanContains(f, "SampleByFirstLast");
                Assert.assertTrue(f.isStableAcrossRewinds());
            }
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try {
                try (RecordCursorFactory f = compile("SELECT a.k, b.id FROM p3v_sym a RIGHT JOIN p3v_batch_b b ON a.k = b.k WHERE a.k = $1", false)) {
                    assertPlanContains(f, "Conditional Filter");
                    Assert.assertTrue(f.isStableAcrossRewinds());
                }
                // Keep outer WHERE stable (a.k = $1) so outer FilteredRecordCursorFactory delegates
                // to ConditionalScanFilterRecordCursorFactory.isStableAcrossRewinds() on unstable base.
                try (RecordCursorFactory f = compile(
                        "SELECT a.k, a.shuf, b.id FROM (SELECT k, timestamp_shuffle('2020-01-01', '2020-01-02') shuf FROM p3v_sym) a "
                                + "RIGHT JOIN p3v_batch_b b ON a.k = b.k WHERE a.k = $1", false)) {
                    assertPlanContains(f, "Conditional Filter");
                    Assert.assertFalse(f.isStableAcrossRewinds());
                }
            } finally {
                bindVariableService.clear();
            }
            // Exercise serial GROUP BY / GroupingSets / StreamGroupBy and non-encoded SortedRecordCursorFactory overrides.
            final boolean isParallelGroupBySaved = sqlExecutionContext.isParallelGroupByEnabled();
            final boolean isOrderBySortSaved = configuration.isSqlOrderBySortEnabled();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, "false");
                final String[] serialStableFactories = {
                        "SELECT sum(v) FROM p3v_sym",
                        "SELECT k, s, count() FROM p3v_sym GROUP BY GROUPING SETS ((k), (s))",
                        "SELECT ts, k, sum(v) FROM p3v_sym GROUP BY ts, k",
                        "SELECT * FROM (SELECT k, v FROM p3v_ts_m UNION ALL SELECT k, v FROM p3v_ts_m) ORDER BY v",
                };
                for (String sql : serialStableFactories) {
                    try (RecordCursorFactory f = compile(sql, false)) {
                        Assert.assertTrue("expected serial isStableAcrossRewinds() == true for: " + sql, f.isStableAcrossRewinds());
                    }
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallelGroupBySaved);
                setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, Boolean.toString(isOrderBySortSaved));
            }
            final String[] unstableFactories = {
                    "SELECT sum(rnd_double()) FROM p3v_sym",
                    "SELECT k, sum(rnd_double()) FROM p3v_sym GROUP BY k",
                    "SELECT k, s, sum(rnd_double()) FROM p3v_sym GROUP BY GROUPING SETS ((k), (s))",
                    "SELECT DISTINCT rnd_int(1, 5, 0) FROM p3v_ts_m",
                    "SELECT * FROM p3v_sym WHERE s IN ('a', 'b') AND systimestamp() > 0",
                    "SELECT * FROM p3v_sym WHERE s NOT IN ('z') AND systimestamp() > 0",
                    "SELECT a.k, b.id FROM p3v_ts_m a FULL JOIN p3v_batch_b b ON a.v > b.u AND systimestamp() > 0",
                    "SELECT ts, avg(rnd_double()) FROM p3v_sym SAMPLE BY 2m FILL(LINEAR)",
            };
            for (String sql : unstableFactories) {
                try (RecordCursorFactory f = compile(sql, false)) {
                    Assert.assertFalse("expected isStableAcrossRewinds() == false for: " + sql, f.isStableAcrossRewinds());
                }
            }

            // Volatile master projections wrapped inside EncodedSortLight+Limit, ASOF JOIN, or SAMPLE BY
            // must propagate isStableAcrossRewinds() == false and stay single-row (exact 24 clock calls).
            execute("CREATE TABLE p3v_va_ts (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO p3v_va_ts
                    SELECT (x - 1)::INT, x::INT, ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000_000L)
                    FROM long_sequence(10)
                    """);
            execute("CREATE TABLE p3v_vr_ts (r INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO p3v_vr_ts
                    SELECT x::INT, ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000_000L)
                    FROM long_sequence(10)
                    """);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public long getMicrosecondTimestamp() {
                    return baseMicros + clockCalls.incrementAndGet() * 1_000L;
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                final String[] unstableWrappedMasters = {
                        "SELECT id, k, dateadd('m', -1, systimestamp()) AS cutoff FROM p3v_a ORDER BY id DESC LIMIT 100",
                        "SELECT a.id, a.k, a.cutoff FROM (SELECT id, k, ts, dateadd('m', -1, systimestamp()) AS cutoff FROM p3v_va_ts) a ASOF JOIN p3v_vr_ts r",
                };
                for (String unstableMaster : unstableWrappedMasters) {
                    try (RecordCursorFactory mFactory = compile(unstableMaster, false)) {
                        Assert.assertFalse("expected isStableAcrossRewinds() == false for: " + unstableMaster,
                                mFactory.isStableAcrossRewinds());
                    }
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        final String expectedPlan = isFullFat ? "Hash Right Outer Join" : "Hash Right Outer Join Light";
                        final String wrappedSql = "SELECT a.id aid, b.id bid FROM (" + unstableMaster + ") a "
                                + "RIGHT JOIN p3v_b b ON b.ts < a.cutoff WHERE a.k = b.k ORDER BY 1, 2";
                        assertQueryWithEvalCount(wrappedSql, isFullFat, ctx, expectedPlan, clockCalls, 24L, """
                                aid\tbid
                                null\t2
                                null\t3
                                """);
                    }
                }
                // Volatile aggregate inside SAMPLE BY must also report isStableAcrossRewinds() == false.
                final String volatileSampleBy = "SELECT ts, max(k) k, max(dateadd('m', -1, systimestamp())) cutoff FROM p3v_va_ts SAMPLE BY 1s";
                try (RecordCursorFactory sbFactory = compile(volatileSampleBy, false)) {
                    Assert.assertFalse("expected isStableAcrossRewinds() == false for volatile SAMPLE BY",
                            sbFactory.isStableAcrossRewinds());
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
                    cursor.collectFrameMemoryPools(pools);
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
                        cursor.collectFrameMemoryPools(pools);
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
                            "buildJitFilter: w=1704067200000000L\n            PageFrame\n                Row forward scan\n                Frame forward scan on: a2"
                    )
                    .returns("x\ty\n1\t10\n");
            assertQuery("SELECT c.y, c2.z FROM c JOIN c2 ON c.k = c2.k WHERE c.k = 1704067200000000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "buildJitFilter: k=1704067200000000000L\n            PageFrame\n                Row forward scan\n                Frame forward scan on: c2"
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

    private static final class TestResourceMemoryTracker extends MemoryTracker {
        TestResourceMemoryTracker(long groupAddress, long processAddress) {
            configureResourceMemory(groupAddress, processAddress);
        }

        @Override
        public void close() {
            closeResourceMemory();
            clearResourceMemory();
            destroyNativeBlock();
        }

        @Override
        public long getQueryId() {
            return 1L;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.QUERY;
        }
    }
}
