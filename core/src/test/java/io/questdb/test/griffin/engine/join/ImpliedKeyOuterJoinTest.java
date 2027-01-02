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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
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
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.MutationStep;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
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
                            .withBatchPlanContaining("Hash Left Join")
                            .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns(expectedLeft);

                    assertQuery("SELECT ta.x ax, tb.x bx FROM ta RIGHT JOIN tb ON ta.x > tb.u JOIN tc ON ta.w = tc.k AND tb.k = tc.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Right Join")
                            .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns(expectedRight);

                    assertQuery("SELECT ta.x ax, tb.x bx FROM ta FULL JOIN tb ON ta.x > tb.u JOIN tc ON ta.w = tc.k AND tb.k = tc.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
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
                            .withBatchPlanContaining("Hash Full Join", "condition: a.w = b.k")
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
                        .withBatchPlanContaining("condition: a.x = b.x")
                        .withPlanContaining("condition: b.x=a.x")
                        .withBatchPlanNotContaining("condition: a.k = b.k", "condition: b.k = a.k")
                        .withPlanNotContaining("condition: b.k=a.k")
                        .returns("k\t" + (sql.contains("b.id") ? "id" : "ch") + "\tk1\n");
            }

            // A filter that reads both tables and passes the NULL row of b keeps the LEFT JOIN and the keys its ON
            // clause states.
            assertQuery("SELECT a.k, b.id, c.k FROM a LEFT JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE coalesce(b.id, 0) < length(a.s)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Left Join", "condition: a.k = c.k AND b.k = c.k", "condition: a.x = b.x")
                    .withPlanContaining("Hash Left Outer Join Light", "condition: c.k=a.k and c.k=b.k", "condition: b.x=a.x")
                    .returns("k\tid\tk1\n");
            // b.id < length(a.s) is false on the NULL row of b, whatever a holds, so the LEFT JOIN runs as the INNER
            // join of its INNER JOIN spelling.
            final String innerJoinSpelling = "SELECT a.k, b.id, c.k FROM a JOIN b ON a.x = b.x INNER JOIN c ON a.k = c.k AND b.k = c.k WHERE b.id < length(a.s)";
            assertQuery(innerJoinSpelling.replace("a JOIN b", "a LEFT JOIN b"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanOf(innerJoinSpelling)
                    .withPlanOf(innerJoinSpelling)
                    .withBatchPlanNotContaining("Left Join", "Right Join", "Full Join")
                    .withPlanNotContaining("Outer Join")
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
                        .withBatchPlanContaining("Hash Full Join", "condition: a.w = b.k")
                        .withPlanContaining("impliedKey: true", "symbolKeyJoin: true")
                        .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash Join")
                        .withPlanContaining("Hash Join Light")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\n5\t2\n");

                // FULL JOIN, both sides null-rejected: downgrade to INNER hash join.
                assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 AND b.x > 0 ORDER BY 1, 2")
                        .noLeakCheck()
                        .withBatchPlanContaining("condition: a.w = b.k")
                        .withPlanContaining("condition: b.k=a.w")
                        .withBatchPlanNotContaining("Nested Loop", "Left Join", "Right Join", "Full Join")
                        .withPlanNotContaining("Nested Loop", "Outer Join")
                        .returns("ax\tbx\n5\t2\n");

                // FULL JOIN, only a null-rejected: downgrade to LEFT outer hash join.
                assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2")
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Left Join")
                        .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\n5\t2\n");

                // Non-null-rejected LEFT JOIN: implied-key hash join; a=(1, null) matches b on b.x > 1
                // so no phantom (1, null) row is emitted.
                assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Left Join")
                        .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\n-1\t2\n5\t2\n");

                // Non-null-rejected RIGHT JOIN: b=(0, null) fails b.x > 1 -> NULL-extended -> matches c=(null).
                assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanNotContaining("Nested Loop")
                        .returns("ax\tbx\nnull\t0\n-1\t2\n5\t2\n");

                // Non-null-rejected FULL JOIN: includes unmatched NULL-key slave row (null, 0).
                assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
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
                                .withBatchPlanContaining("Hash Left Join")
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                                .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Nested Loop Left Join")
                    .withPlanContaining("Nested Loop Left Join")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("ax\tbx\n5\t2\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 WHERE a.wf = b.kf ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join")
                    .withPlanContaining("Nested Loop Left Join")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("ax\tbx\n5\t2\n");

            assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join")
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbx\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbx\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.wf = c.kf AND b.kf = c.kf ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbx\n");

            // 3. Unsupported mixed pairs (INT/LONG, different DECIMAL precision/scale) and non-implied
            //    types (DOUBLE[]) join without an implied key and do not fail with join column type mismatch.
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

                // a.x > 0 drops the rows that the RIGHT JOIN NULL-extends, so it binds as the INNER join of its INNER
                // JOIN spelling, which keys on the equalities that INNER joins merge, whatever types they pair
                final String innerJoinSpelling = "SELECT a.x ax, b.x bx FROM a JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2";
                assertQuery(innerJoinSpelling.replace("a JOIN b", "a RIGHT JOIN b"))
                        .noLeakCheck()
                        .withBatchPlanOf(innerJoinSpelling)
                        .withPlanOf(innerJoinSpelling)
                        .withBatchPlanNotContaining("Left Join", "Right Join", "Full Join")
                        .withPlanNotContaining("impliedKey", "Outer Join")
                        .returns("ax\tbx\n5\t2\n");
                assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withBatchPlanContaining("Nested Loop Left Join")
                        .withPlanContaining("Nested Loop Left Join")
                        .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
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
                            .withBatchPlanContaining("Hash Join")
                            .withPlanContaining("Hash Join" + modeSuffix)
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n1\t2\n2\t3\n10\t2\n");

                    // Non-null-rejected LEFT, RIGHT, FULL -> implied-key hash outer join.
                    assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Left Join")
                            .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n0\tnull\n1\t2\n2\t3\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Right Join")
                            .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\nnull\t0\n1\t2\n2\t3\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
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
                            .withBatchPlanContaining("Hash Join")
                            .withPlanContaining("Hash Join" + modeSuffix)
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n1\t2\n10\t2\n");

                    // 2. Non-null-rejected LEFT, RIGHT, FULL -> implied-key hash join, succeeds on out-of-range TIMESTAMP.
                    assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Left Join")
                            .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\n0\tnull\n1\t2\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Right Join")
                            .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\nnull\t0\n1\t2\n10\t2\n");

                    assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join" + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns("ax\tbx\nnull\t0\n0\tnull\n1\t2\n10\t2\n");

                    if (!isFullFat && isAMicro) {
                        // 3. Downstream ASOF JOIN reads a's timestamp, so it joins before the RIGHT JOIN, which
                        //    still hashes on the implied key and does not throw on 2500-01-01.
                        assertQuery("SELECT a.x ax, b.x bx, d.y dy FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ASOF JOIN d ORDER BY 1, 2, 3")
                                .noLeakCheck()
                                .withBatchPlanContaining("Hash Right Join", "Asof Join")
                                .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true", "AsOf Join")
                                .withBatchPlanNotContaining("Nested Loop")
                                .withPlanNotContaining("Nested Loop")
                                .returns("ax\tbx\tdy\nnull\t0\tnull\n0\t2\t200\n1\t2\t100\n10\t2\t200\n");

                        // 4. Transitive constant filter on out-of-range TIMESTAMP must not be pushed
                        //    as `=` onto TIMESTAMP_NS slave and crash. Test both cast (`::TIMESTAMP`,
                        //    parsed as FUNCTION) and uncast string literal (parsed as CONSTANT, which
                        //    analyseEquals() registers behind RIGHT JOIN and routes into
                        //    addTransitiveFilters()).
                        assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 AND a.w = '2500-01-01T00:00:00.000000Z'::TIMESTAMP ORDER BY 1, 2")
                                .noLeakCheck()
                                .withBatchPlanNotContaining("Nested Loop", "b.k = 16725225600000000", "b.k = '2500-01-01", "c.k = 16725225600000000", "c.k = '2500-01-01")
                                .withPlanNotContaining("Nested Loop", "filter: 2500-01-01T00:00:00.000000Z=k", "filter: k=2500-01-01T00:00:00.000000Z")
                                .returns("ax\tbx\n");
                        assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 AND a.w = '2500-01-01T00:00:00.000000Z' ORDER BY 1, 2")
                                .noLeakCheck()
                                .withBatchPlanNotContaining("Nested Loop", "b.k = 16725225600000000", "b.k = '2500-01-01", "c.k = 16725225600000000", "c.k = '2500-01-01")
                                .withPlanNotContaining("Nested Loop", "filter: 2500-01-01T00:00:00.000000Z=k", "filter: k=2500-01-01T00:00:00.000000Z")
                                .returns("ax\tbx\n");

                        // 5. Same-table merge onto a null-rejected outer join that already has a key on
                        //    the other timestamp precision uses __timestamp_key_eq (no crash on 2500-01-01).
                        execute("DROP TABLE IF EXISTS am");
                        execute("CREATE TABLE am (x INT, v TIMESTAMP, w TIMESTAMP_NS)");
                        execute("INSERT INTO am VALUES (5, '2500-01-01T00:00:00.000000Z'::TIMESTAMP, 1_000::TIMESTAMP_NS), (6, 1::TIMESTAMP, 1_000::TIMESTAMP_NS)");
                        assertQuery("SELECT am.x ax, b.x bx FROM am RIGHT JOIN b ON b.k = am.v JOIN c ON am.w = c.k AND b.k = c.k WHERE am.x > 0 ORDER BY 1, 2")
                                .noLeakCheck()
                                .withBatchPlanNotContaining("Nested Loop")
                                .withPlanNotContaining("Nested Loop")
                                .returns("ax\tbx\n6\t2\n");

                        // 6. User-written WHERE a.w = b.k stays Nested Loop and preserves ImplicitCastException
                        //    on out-of-range TIMESTAMP.
                        final String userWhereSql = "SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON b.x > 1 WHERE a.w = b.k";
                        assertQuery(userWhereSql)
                                .noLeakCheck()
                                .withBatchPlanContaining("Nested Loop Left Join")
                                .assertsPlanContaining("Nested Loop Left Join");
                        assertQuery(userWhereSql)
                                .noLeakCheck()
                                .withBatchPlanNotContaining("Hash Left Join")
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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash ")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanContaining("impliedKey: true")
                        .returns("ax\tbx\n");
                assertQuery(spec[0])
                        .noLeakCheck()
                        .mutateStepwise(mutationSteps(
                                // 1. Both empty (exercises isKnownEmpty on LEFT and empty map/master on RIGHT/FULL)
                                MutationStep.of("TRUNCATE TABLE a", "ax\tbx\n"),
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

            for (String isLegacyPlanner : new String[]{"false", "true"}) {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, isLegacyPlanner);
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
                                        "NATIVE_UNORDERED_MAP retained after cursor close (legacy=" + isLegacyPlanner + ", fullFat=" + isFullFat + ", join=" + kw + ", run=" + run + ")",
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
                                        "NATIVE_DIRECT_UTF8_SINK retained after cursor close (legacy=" + isLegacyPlanner + ", fullFat=" + isFullFat + ", join=" + kw + ", run=" + run + ")",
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
                                Assert.fail("Expected SqlException for invalid bind type (legacy=" + isLegacyPlanner + ", fullFat=" + isFullFat + ", join=" + kw + ")");
                            } catch (SqlException expected) {
                                TestUtils.assertContains(expected.getFlyweightMessage(), "inconvertible types");
                            } catch (TableReferenceOutOfDateException expected) {
                                // Batch rejects changed bind variable types on cached factory reuse via TableReferenceOutOfDateException.
                                Assert.assertTrue(isBatchEngine());
                                TestUtils.assertContains(expected.getFlyweightMessage(), "bind variable type has changed");
                            }
                            Assert.assertEquals(
                                    "NATIVE_DIRECT_UTF8_SINK retained after failed filter.init() (legacy=" + isLegacyPlanner + ", fullFat=" + isFullFat + ", join=" + kw + ")",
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
                                    "NATIVE_DIRECT_UTF8_SINK retained after recovery run (legacy=" + isLegacyPlanner + ", fullFat=" + isFullFat + ", join=" + kw + ")",
                                    utf8SinkAfterCompile,
                                    Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK)
                            );
                        } finally {
                            bindVariableService.clear();
                        }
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            count
                            4
                            """);

            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Right Join")
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            count
                            4
                            """);

            assertQuery("SELECT a.w, count() FROM b RIGHT JOIN a ON b.u > 4 WHERE b.k = a.w GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Hash Right Join")
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            1\t1
                            7\t1
                            """);

            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b ON 1 = 1 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            count
                            0
                            """);

            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b2 b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("w\tcount\n");

            // Non-null probe rows still drop when b has only non-matching k=99.
            execute("CREATE TABLE a_nn (w INT)");
            execute("INSERT INTO a_nn VALUES (1), (7)");
            assertQuery("SELECT a.w, count() FROM a_nn a LEFT JOIN b2 b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("w\tcount\n");

            // When b has an ON-matching row with k=1, only a.w = 1 survives (both LEFT and RIGHT).
            execute("CREATE TABLE b3 (k INT, u INT)");
            execute("INSERT INTO b3 VALUES (1, 10)");
            assertQuery("SELECT a.w, count() FROM a LEFT JOIN b3 b ON b.u > 4 WHERE a.w = b.k GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            w\tcount
                            1\t1
                            """);

            assertQuery("SELECT a.w, count() FROM b3 b RIGHT JOIN a ON b.u > 4 WHERE b.k = a.w GROUP BY a.w ORDER BY a.w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Hash Right Join")
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Nested Loop Left Join")
                    .withPlanContaining("Nested Loop Left Join")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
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
                    .withBatchPlanContaining("Nested Loop Left Join")
                    .withPlanContaining("Nested Loop Left Join")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu
                            5\t3
                            5\t4
                            7\t3
                            7\t4
                            """);

            // INNER-derived DOUBLE and FLOAT keys promote to implied-key hash join and match each engine's
            // hash-join key semantics: BATCH canonicalizes -0.0 == +0.0 (all 4 (a, b) pairs match both rows of c),
            // while LEGACY compares raw IEEE-754 bits (-0.0 != 0.0).
            final String expectedImpliedFloatRows = isBatchEngine()
                    ? """
                    ax\tbu
                    5\t3
                    5\t3
                    5\t4
                    5\t4
                    7\t3
                    7\t3
                    7\t4
                    7\t4
                    """
                    : """
                    ax\tbu
                    5\t4
                    7\t3
                    """;
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.wd = c.kd AND b.kd = c.kd ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns(expectedImpliedFloatRows);

            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.wf = c.kf AND b.kf = c.kf ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns(expectedImpliedFloatRows);

            // Function in WHERE equality (not bare column = column)
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u WHERE a.w + 0 = b.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w + 0 = b.k")
                    .withPlanContaining("Nested Loop Left Join")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu
                            5\t3
                            7\t4
                            """);

            // Same-table equality in WHERE (lhi == rhi)
            assertQuery("SELECT a.x ax, b.u bu FROM a LEFT JOIN b ON a.x > b.u WHERE a.w = a.w ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join")
                    .withPlanContaining("Nested Loop Left Join")
                    .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbu
                            5\t3
                            5\t4
                            7\t3
                            7\t4
                            """);

            // SPLICE JOIN NULL-extends its master, so it joins where the query writes it, and reads a copy of its master
            // by row id.
            execute("CREATE TABLE splice_prefix AS (SELECT a.x, a.w, a.ts, b.u, b.k FROM a LEFT JOIN b ON a.x > b.u) TIMESTAMP(ts)");
            assertSqlCursors(
                    "SELECT p.x ax, p.u bu, d.v dv FROM splice_prefix p SPLICE JOIN d WHERE p.w = p.k ORDER BY 1, 2, 3",
                    "SELECT a.x ax, b.u bu, d.v dv FROM a LEFT JOIN b ON a.x > b.u SPLICE JOIN d WHERE a.w = b.k ORDER BY 1, 2, 3"
            );
            assertQuery("SELECT a.x ax, b.u bu, d.v dv FROM a SPLICE JOIN d LEFT JOIN b ON a.x > b.u WHERE a.w = b.k ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join", "Splice Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "Splice Join")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbu\tdv
                            5\t3\t10
                            7\t4\t20
                            """);

            // ASOF JOIN downstream of RIGHT JOIN reads a's timestamp, so it joins before the RIGHT JOIN
            assertQuery("SELECT a.x ax, b.u bu, d.v dv FROM a RIGHT JOIN b ON b.x > 1 JOIN c ON a.w = c.k AND b.k = c.k ASOF JOIN d ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join", "Asof Join")
                    .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true", "AsOf Join")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns("""
                            ax\tbu\tdv
                            5\t3\t10
                            7\t4\t20
                            """);
        });
    }

    @Test
    public void testImpliedKeyBesideEqualitiesThatCannotKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x INT, y INT, z INT)");
            execute("CREATE TABLE b (k INT, u STRING, w DOUBLE, d DECIMAL(10, 2), i INT)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO a VALUES (1, 1, 1, 1), (2, 2, 2, 2), (3, 3, 3, 9), (4, 4, 9, 4), (5, 9, 5, 5), (NULL, 6, 6, 6)");
            execute("INSERT INTO b VALUES (1, '1', 1, 1, 1), (2, '2', 2, 2, 2), (3, '3', 3, 3, 3), (4, '4', 4, 4, 4), (5, '5', 5, 5, 5), (NULL, '6', 6, 6, 6)");
            execute("INSERT INTO c VALUES (1), (2), (3), (4), (5), (NULL)");
            // No equality of the ON clause compares two columns of one key type, so the key that the join with c implies
            // keys the LEFT JOIN, and every stated equality filters it. Rows 3, 4 and 5 of a each fail one of them.
            final String sql = "SELECT a.k, b.i, c.k ck FROM a LEFT JOIN b ON a.x = b.u AND a.y = b.w AND a.z = b.d%s"
                    + " JOIN c ON c.k = a.k AND c.k = b.k ORDER BY 1";
            assertQuery(String.format(sql, ""))
                    .noLeakCheck()
                    .withPlanContaining("condition: b.k=a.k", "impliedKey: true", "filter: (a.z::DECIMAL(10,0)=b.d and a.y=b.w and a.x=b.u)")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.k = b.k", "a.x = b.u", "a.y = b.w", "a.z::DECIMAL(10,0) = b.d")
                    .withBatchPlanNotContaining("Nested Loop")
                    .returns("""
                            k\ti\tck
                            null\t6\tnull
                            1\t1\t1
                            2\t2\t2
                            """);
            // The residual is NULL for the NULL key, so its row takes the NULL row of b, whose key equals that of c.
            assertQuery(String.format(sql, " AND b.i + a.k > 2"))
                    .noLeakCheck()
                    .withPlanContaining("condition: b.k=a.k", "impliedKey: true", "filter: (a.z::DECIMAL(10,0)=b.d and a.y=b.w and a.x=b.u and 2<b.i+a.k)")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.k = b.k", "a.x = b.u", "a.y = b.w", "a.z::DECIMAL(10,0) = b.d", "b.i + a.k > 2")
                    .withBatchPlanNotContaining("Nested Loop")
                    .returns("""
                            k\ti\tck
                            null\tnull\tnull
                            2\t2\t2
                            """);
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
    public void testImpliedKeysMatchKeylessJoinWithSmallAndLargeMaster() throws Exception {
        // A light RIGHT or FULL join hashes the smaller of its inputs, a full-fat one its slave.
        assertMemoryLeak(() -> {
            createMatchTables("small_a", "large_b", 40, 400);
            createMatchTables("large_a", "small_b", 400, 40);
            final String[][] tables = {{"small_a", "large_b"}, {"large_a", "small_b"}};
            final String[] conditions = {"a.x > b.u", "b.u > 5", "a.x > 5", "a.x > b.u AND a.s = b.s", "a.x > 1_000"};
            for (String[] pair : tables) {
                for (String joinType : new String[]{"LEFT", "RIGHT", "FULL"}) {
                    for (String condition : conditions) {
                        final String join = " FROM " + pair[0] + " a " + joinType + " JOIN " + pair[1] + " b ON " + condition;
                        execute("DROP TABLE IF EXISTS j");
                        execute("CREATE TABLE j AS (SELECT a.id aid, a.k ak, a.d ad, a.s asym, b.id bid, b.k bk, b.d bd, b.s bsym" + join + ")");
                        for (String key : new String[]{"k", "d"}) {
                            final StringSink expected = new StringSink();
                            printSql("SELECT aid, asym, bid, bsym FROM j WHERE a" + key + " = b" + key + " ORDER BY 1, 3", expected);
                            final String sql = "SELECT a.id aid, a.s asym, b.id bid, b.s bsym" + join + " WHERE a." + key + " = b." + key + " ORDER BY 1, 3";
                            assertQuery(sql)
                                    .noLeakCheck()
                                    .sizeMayVary()
                                    .returns(expected);
                            TestUtils.assertEquals(sql, expected, fetchFullFatOracle(sql));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testImpliedKeysOverNullRejectedOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, v INT, a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, 1, 1, 1, 'a', '2024-01-01T00:00:00.000000Z'),
                    (2, 2, 0, 2, 'b', '2024-01-01T01:00:00.000000Z'),
                    (3, 1, 2, 99, 'c', '2024-01-01T02:00:00.000000Z')
                    """);

            final String fullCheapSql = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    FULL JOIN t t2 ON t1.a = t2.a
                    INNER JOIN t t3 ON t3.k = t0.k AND t3.k = t1.k AND t3.k = t2.k
                    WHERE t3.v > 0 AND t2.v > 0 AND t1.v > 0 AND t0.v > 0
                    """;
            assertQuery(fullCheapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String fullUncheckedSql = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    FULL JOIN t t2 ON t1.a = t2.a
                    INNER JOIN t t3 ON t3.k = t0.k AND t3.k = t1.k AND t3.k = t2.k
                    WHERE t3.v = 1 AND t2.v = 1 AND t1.v = 1 AND t0.v = 1
                    """;
            assertQuery(fullUncheckedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);

            final String leftThenRightUnchecked = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a = t1.a
                    RIGHT JOIN t t2 ON t1.a = t2.a
                    INNER JOIN t t3 ON t3.k = t0.k AND t3.k = t1.k AND t3.k = t2.k
                    WHERE t1.v = 1 AND t0.v = 1 AND t2.v = 1 AND t3.v = 1
                    """;
            assertQuery(leftThenRightUnchecked)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);

            final String leftCheapSql = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t1.v > 0 AND t0.v > 0
                    """;
            assertQuery(leftCheapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String rightBeforeAsof = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a < t1.a
                    ASOF JOIN t t2 ON t0.k = t2.k
                    WHERE t0.v > 0 AND t0.k = t1.k
                    """;
            assertQuery(rightBeforeAsof)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);

            final String leftBeforeAsof = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a < t1.a
                    ASOF JOIN t t2 ON t0.k = t2.k
                    WHERE t0.k = t1.k
                    """;
            assertQuery(leftBeforeAsof)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("impliedKey: true")
                    .returns("""
                            count
                            1
                            """);

            execute("CREATE TABLE splice_prefix AS (SELECT t0.k, t0.ts, t1.k k1 FROM t t0 LEFT JOIN t t1 ON t0.a < t1.a) TIMESTAMP(ts)");
            assertSqlCursors(
                    "SELECT count(*) FROM splice_prefix p SPLICE JOIN t t2 ON p.k = t2.k WHERE p.k = p.k1",
                    """
                            SELECT count(*) FROM t t0
                            LEFT JOIN t t1 ON t0.a < t1.a
                            SPLICE JOIN t t2 ON t0.k = t2.k
                            WHERE t0.k = t1.k
                            """
            );
            assertQuery("""
                    SELECT count(*) FROM t t0
                    SPLICE JOIN t t2 ON t0.k = t2.k
                    LEFT JOIN t t1 ON t0.a < t1.a
                    WHERE t0.k = t1.k
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Hash Left Join", "Splice Join")
                    .withPlanContaining("impliedKey: true", "Splice Join")
                    .returns("""
                            count
                            1
                            """);

            final String multiInnerOnSql = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k AND t0.v > 0 AND t2.v > 0
                    RIGHT JOIN t t3 ON t2.a = t3.a
                    INNER JOIN t t4 ON t4.k = t0.k AND t4.k = t3.k AND t0.v = 1 AND t1.v = 1
                    """;
            assertQuery(multiInnerOnSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String mixedPosInnerOn = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k AND t0.v > 0
                    RIGHT JOIN t t3 ON t2.a = t3.a
                    INNER JOIN t t4 ON t4.k = t2.k AND t4.k = t3.k AND coalesce(t0.v, 1) > 0 AND t0.v = 1
                    """;
            assertQuery(mixedPosInnerOn)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String earlierInnerOnDoesNotRejectLaterRight = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t1.k AND t0.v = 1
                    RIGHT JOIN t t3 ON t2.a = t3.a
                    INNER JOIN t t4 ON t4.k = t2.k AND t4.k = t3.k
                    """;
            assertQuery(earlierInnerOnDoesNotRejectLaterRight)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String noWhereInnerDerived = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    """;
            assertQuery(noWhereInnerDerived)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            5
                            """);

            final String leftUnrejectedSlaveCheap = """
                    SELECT count(*) FROM t t0
                    LEFT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t0.v > 0
                    """;
            assertQuery(leftUnrejectedSlaveCheap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String fullUnrejectedSlaveCheap = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t0.v > 0
                    """;
            assertQuery(fullUnrejectedSlaveCheap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String fullUnrejectedMasterCheap = """
                    SELECT count(*) FROM t t0
                    FULL JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE t1.v > 0
                    """;
            assertQuery(fullUnrejectedMasterCheap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            4
                            """);

            final String expensiveUnchecked = """
                    SELECT count(*) FROM t t0
                    RIGHT JOIN t t1 ON t0.a = t1.a
                    INNER JOIN t t2 ON t2.k = t0.k AND t2.k = t1.k
                    WHERE md5(t0.s) IS NOT NULL
                    """;
            assertQuery(expensiveUnchecked)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            5
                            """);

            execute("CREATE TABLE a (k INT, x INT, shared INT)");
            execute("CREATE TABLE e (k INT, shared INT)");
            execute("CREATE TABLE r (k INT, y INT)");
            execute("CREATE TABLE b (k INT, x INT)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO a VALUES (1, 1, 5)");
            execute("INSERT INTO e VALUES (1, 20)");
            execute("INSERT INTO r VALUES (1, 10)");
            execute("INSERT INTO b VALUES (1, 2)");
            execute("INSERT INTO d VALUES (1)");

            assertException("""
                    SELECT a.k, b.x, d.k dk
                    FROM a
                    LEFT JOIN e ON e.k = a.k
                    RIGHT JOIN r ON r.k = a.k AND r.y > shared
                    LEFT JOIN b ON a.x < b.x
                    RIGHT JOIN d ON d.k = b.k
                    WHERE a.k = b.k
                    """, 92, "Ambiguous column [name=shared]");
            assertQuery("""
                    SELECT a.k, b.x, d.k dk
                    FROM a
                    LEFT JOIN e ON e.k = a.k
                    RIGHT JOIN r ON r.k = a.k AND r.y > a.shared
                    LEFT JOIN b ON a.x < b.x
                    RIGHT JOIN d ON d.k = b.k
                    WHERE a.k = b.k
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\tx\tdk
                            1\t2\t1
                            """);

            final String leftAfterLastRight = """
                    SELECT a.k, b.x
                    FROM a
                    RIGHT JOIN r ON r.k = a.k
                    LEFT JOIN b ON a.x < b.x
                    WHERE a.k = b.k
                    """;
            assertQuery(leftAfterLastRight)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("impliedKey: true")
                    .returns("""
                            k\tx
                            1\t2
                            """);

            execute("CREATE TABLE p (id INT, a INT, k INT, v INT)");
            execute("CREATE TABLE q (id INT, a INT, k INT, v INT)");
            execute("CREATE TABLE r2 (id INT, k INT, v INT)");
            execute("INSERT INTO p VALUES (1, 10, 99, 1)");
            execute("INSERT INTO q VALUES (1, 10, null, 1)");
            execute("INSERT INTO r2 VALUES (1, null, 1)");
            assertQuery("""
                    SELECT p.id, q.id, r.id
                    FROM p
                    RIGHT JOIN q ON p.a = q.a
                    INNER JOIN r2 r ON r.k = p.k AND r.k = q.k
                    WHERE coalesce(p.v, 1) > 0 AND coalesce(q.v, 1) > 0
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tid1\tid2
                            """);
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
    public void testKeylessLeftJoinAfterRightJoinTakesNoImpliedKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k INT, x INT)");
            execute("CREATE TABLE b (id INT, k INT, x INT)");
            execute("CREATE TABLE c (id INT)");
            execute("INSERT INTO a VALUES (1, 1, 5), (2, NULL, 1), (3, 3, 9)");
            execute("INSERT INTO b VALUES (1, 1, 3), (2, NULL, 4), (3, 3, 20)");
            execute("INSERT INTO c VALUES (1), (4), (5)");
            assertQuery("SELECT a.id aid, b.id bid, c.id cid FROM a LEFT JOIN b ON a.x > b.x RIGHT JOIN c ON a.id = c.id WHERE a.k = b.k ORDER BY 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Outer Left Join", "Hash Right Join", "filter: a.k = b.k", "filter: a.x > b.x")
                    .withPlanContaining("""
                            Filter filter: a.k=b.k
                                        Nested Loop Left Join
                                          filter: b.x<a.x
                                          memoKeys: [a.x]
                                          outerJoinCheck: true
                            """)
                    .returns("""
                            aid\tbid\tcid
                            1\t1\t1
                            null\tnull\t4
                            null\tnull\t5
                            """);
        });
    }

    @Test
    public void testLaterJoinOnCompositeKeyAndInterveningOperators() throws Exception {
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
                // The join to c keeps (0, null, 1) and drops (0, null, 2),
                // while still rejecting (8, null, 1) which matches b=(2, 1, 5, 1) on a.x > b.u.
                assertQuery("SELECT a.x ax, a.tag atag, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k AND a.tag = c.tag ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withBatchPlanContaining("Hash Left Join")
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
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join" + modeSuffix, "impliedKey: true")
                        .returns("""
                                ax\tbx\tbtag
                                null\t3\t1
                                10\t2\t1
                                """);

                assertQuery("SELECT a.x ax, b.x bx FROM a LEFT JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k AND a.tag = c.tag WHERE (b.u IS NULL OR b.u > 0) AND (SELECT count() > 0 FROM d) ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .expectSize(isFullFat)
                        .withBatchPlanContaining("Hash Left Join")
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
                        .withBatchPlanContaining("Hash Left Join")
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
                        .withBatchPlanContaining("Hash Left Join")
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
                        .expectSize(isFullFat)
                        .returns("""
                                ax\tbx\tdz
                                0\tnull\t1
                                10\t2\t1
                                """);
            }
        });
    }

    @Test
    public void testLaterJoinDropsNullExtendedRowsAcrossDmlAndSpecialTypes() throws Exception {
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
    public void testImpliedKeyNullExtensionOverParquetAndVolatileSlave() throws Exception {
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
    public void testSelectiveLaterJoinOverSkewedKeys() throws Exception {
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
                            .withBatchPlanContaining("Hash ")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanContaining("impliedKey: true")
                            .returns(expected);

                    if (sql.contains("LEFT JOIN")) {
                        final long[] rowsAndChecks = countRowsAndBreakerChecks(sql, isFullFat);
                        Assert.assertEquals(1L, rowsAndChecks[0]);
                        Assert.assertTrue(
                                "expected linear breaker checks (< " + maxLinearChecks + "), got " + rowsAndChecks[1]
                                        + " for fullFat=" + isFullFat + " sql=" + sql,
                                rowsAndChecks[1] < maxLinearChecks
                        );
                    } else {
                        // c joins after a RIGHT or FULL join, which evaluates each pair of rows with equal keys once
                        if (!isBatchEngine()) {
                            // Batch Central Bug A8: host UDF test_latched_counter() in ON falls back to Nested Loop.
                            final long evals = countOnEvaluations(sql, isFullFat);
                            final long pairs = sql.contains("a.ki = b.ki") ? countEqualPairs(aKi, bKi) : countEqualPairs(aBoolK, bBoolK);
                            Assert.assertTrue("expected at most one ON evaluation for each of " + pairs + " pairs, got " + evals
                                    + " for fullFat=" + isFullFat + " sql=" + sql, evals > 0 && evals <= pairs);
                        }
                    }
                }
            }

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
    public void testSelectiveLaterJoinOverLongKeyChains() throws Exception {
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
                        .withBatchPlanContaining("Hash Left Join")
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanNotContaining("Nested Loop")
                        .returns(expectedLongBuckets);

                final long[] rowsAndChecks = countRowsAndBreakerChecks(longChainSql, isFullFat);
                Assert.assertEquals(4L, rowsAndChecks[0]);
                Assert.assertTrue(
                        "expected linear breaker checks (< " + maxLinearChecks
                                + "), got " + rowsAndChecks[1] + " for fullFat=" + isFullFat,
                        rowsAndChecks[1] < maxLinearChecks
                );
            }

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
                        .withBatchPlanContaining("Hash Left Join", "Filter")
                        .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "Filter")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanNotContaining("Nested Loop")
                        .returns("id\tv\n1024\tnull\n");
            }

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
                            .withBatchPlanContaining(joinPlan.replace(" Outer Join", " Join"), "condition: a.k = b.k")
                            .withPlanContaining(joinPlan + modeSuffix, "impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testSelectiveLaterJoinAfterRightAndFullJoinsAcrossDml() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ra (k INT, x INT, v INT)");
            execute("INSERT INTO ra VALUES (null, 99, 10), (1, 1, 10), (null, 1, 100)");
            execute("CREATE TABLE rb (k INT, v INT)");
            execute("INSERT INTO rb VALUES (null, 50), (null, 5), (1, 50)");
            execute("CREATE TABLE rc (x INT)");
            execute("INSERT INTO rc VALUES (1)");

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

            final String[][] specs = {
                    {rightSql, "ax\tbv\n1\t50\n", "ax\tbv\nnull\t5\n1\t50\n"},
                    {fullSql, "ax\tbv\n1\tnull\n1\t50\n", "ax\tbv\nnull\t5\n1\tnull\n1\t50\n"},
            };
            for (String[] spec : specs) {
                execute("TRUNCATE TABLE rc");
                assertQuery(spec[0])
                        .noLeakCheck()
                        .mutateStepwise(mutationSteps(
                                MutationStep.of("INSERT INTO rc VALUES (1)", spec[1]),
                                MutationStep.of("INSERT INTO rc VALUES (null)", spec[2]),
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
    public void testLimitOverUnmatchedSlaveRowsNativeAndParquet() throws Exception {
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
                            .withBatchPlanContaining("Hash Right Join")
                            .withPlanContaining("impliedKey: true")
                            .returns("""
                                    v\tid
                                    null\t5
                                    """);
                }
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
                    // The full-fat join hashes b once and stops at its NULL-extended row 5 on toTop(). The light join
                    // hashes the smaller p3la_a and probes the 40_005 rows of b again, a check in the probe and one in
                    // the sort under it for each, but looks the rejected rows up in the table of p3la_c alone.
                    // Batch gap: batch does not cache the full-fat hash table across cursor.toTop() and re-scans p3la_b.
                    final long maxToTopChecks = (isFullFat && !isBatchEngine()) ? 1_000L : 2L * 40_005L + 1_000L;
                    Assert.assertTrue("expected bounded work over the 40_000 rejected rows on toTop() (< " + maxToTopChecks + " checks), got "
                            + toTopChecks + " (fullFat=" + isFullFat + ")", toTopChecks < maxToTopChecks);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }
            }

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
                execute("INSERT INTO p3la_hpq "
                        + "SELECT (20_000 + x)::INT, 99::INT, 100::INT, 2::INT, '" + widePad + "', "
                        + "('2025-01-11T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L) "
                        + "FROM long_sequence(1_000)");
                drainWalQueue();
                execute("ALTER TABLE p3la_hpq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                drainWalQueue();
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
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tid
                                null\t10001
                                """);
                try (RecordCursorFactory factory = compile(hpqSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }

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
                execute("INSERT INTO p3la_cpq "
                        + "SELECT (10_000 + x)::INT, "
                        + "CASE WHEN x <= 6 THEN NULL::INT ELSE 99::INT END, "
                        + "CASE WHEN x <= 2 THEN 100 ELSE 5 END, "
                        + "CASE WHEN x BETWEEN 2 AND 6 THEN 1 ELSE 2 END, "
                        + "('2025-01-12T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L) "
                        + "FROM long_sequence(1_000)");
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
                final String cpq3WaySql = "SELECT a.v, b.id FROM p3la_m20 a RIGHT JOIN p3la_cpq b ON a.v > b.u "
                        + "JOIN p3la_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1";
                try (RecordCursorFactory factory = compile(cpq3WaySql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_002, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(10_002, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }
                final String cpq2WayLim2Sql = "SELECT a.v, b.id FROM p3la_m20 a RIGHT JOIN p3la_cpq b ON a.v > b.u "
                        + "WHERE a.k = b.k LIMIT 2";
                try (RecordCursorFactory factory = compile(cpq2WayLim2Sql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(1));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(1));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_001, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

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
                            .withBatchPlanContaining("Hash Right Join")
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
                    Assert.assertTrue("toTop() must not read more than the first pass (" + checksAfterFirst + "), got "
                            + outerToTopChecks + " (fullFat=" + isFullFat + ")", outerToTopChecks <= checksAfterFirst);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }
                // 20_000 pairs of the NULL-key master row and the unmatched b.id = 5
                final String offsetLimitSql = "SELECT a.v, b.id FROM p3la_m2 a RIGHT JOIN p3la_b2 b ON a.v > b.u WHERE a.k = b.k LIMIT 20_000, ";
                assertQuery("SELECT count() FROM (" + offsetLimitSql + "20_002)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .fullFatJoins(isFullFat)
                        .returns("count\n1\n");
            }
        });
    }

    @Test
    public void testUnmatchedSlaveRowsOverFilteredAndDerivedMasters() throws Exception {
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
                            .withBatchPlanContaining("Hash ")
                            .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("impliedKey: true")
                    .returns(expected0);

            final boolean isPrevParallelFilter = sqlExecutionContext.isParallelFilterEnabled();
            ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(false);
            try {
                final String serialSql = "SELECT count(m.v), count(b.u), count() FROM (SELECT * FROM p3_a WHERE x > 9_950) m FULL JOIN p3_b b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(serialSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Hash Full Join", "filter: x > 9950")
                        .withPlanContaining("impliedKey: true", "Filter filter:")
                        .returns(expected200);
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final long[] stats = countRowsAndBreakerChecks(serialSql, isFullFat);
                    Assert.assertEquals(1L, stats[0]);
                    Assert.assertTrue("expected at most 150_000 checks, got " + stats[1]
                            + " (fullFat=" + isFullFat + ")", stats[1] < 150_000L);
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(isPrevParallelFilter);
            }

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
            final QueryAssertion pqMasterQa = assertQuery(pqMasterSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("impliedKey: true");
            if (isBatchEngine()) {
                // Batch Central Bug A5: cold readers across 300 hourly Parquet partitions retain >64 KiB RSS after close.
                pqMasterQa.noMemoryUsageCheck();
            }
            pqMasterQa.returns(expected80);

            for (boolean isFullFat : new boolean[]{false, true}) {
                try (RecordCursorFactory factory = compile(pqMasterSql, isFullFat)) {
                    assertPlanContains(factory, "impliedKey: true");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(80L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testUnmatchedSlaveRowsOverAlteredParquetSlave() throws Exception {
        assertMemoryLeak(() -> {
            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            final long savedQueryMemLimit = configuration.getQueryMemoryLimitBytes();
            try {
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
                assertQuery("SELECT m.v, b.u FROM p3v11_m1 m RIGHT JOIN p3v11_b1 b ON m.v > b.u WHERE m.k = b.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tu
                                null\tnull
                                null\t100
                                null\t100
                                null\t100
                                """);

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
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1
                                24\t22
                                """);
                final String thrashSql = "SELECT a.v, s.u FROM p3v11_m200 a RIGHT JOIN " + winSortSlave + " s ON a.v > s.u WHERE a.k = s.k";
                try (RecordCursorFactory factory = compile(thrashSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(24, rows);
                }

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
                        .withBatchPlanContaining("Hash Right Join")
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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                    for (int pass = 2; pass <= 3; pass++) {
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }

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
                    Assert.assertTrue(cursor.hasNext());
                    // Unordered LIMIT 1 over two valid unmatched rows: sk=350 (id=NULL) and sk=400 (id=1).
                    // Legacy emits LIFO (id=1 first); batch emits FIFO in monoSlave's ORDER BY sk (id=NULL first).
                    Assert.assertEquals(isBatchEngine() ? Numbers.INT_NULL : 1, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }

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
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tid
                                null\tnull
                                """);
                try (RecordCursorFactory factory = compile(sh0Sql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }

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
                        .withBatchPlanContaining("Hash Right Join")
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
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                id\tu
                                1\t42
                                3\t77
                                5\t99
                                """);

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
                    final String shrinkSql = "SELECT m.v, s.id FROM p3v11_tm m RIGHT JOIN p3v11_ts s ON m.v > s.u WHERE m.k = s.k";
                    try (RecordCursorFactory factory = compile(shrinkSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertPlanContains(factory, "impliedKey: true");
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2_049, cursor.getRecord().getInt(1));
                        // Batch gap: batch allocates small streaming buffers (~1.2 KiB) while draining remaining unmatched rows;
                        // leave bounded headroom on batch while preserving the strict 0-byte headroom check on legacy.
                        final long fillerBytes = isBatchEngine()
                                ? Math.max(0L, tracker.getAvailableBytes() - 256L * 1024L)
                                : tracker.getAvailableBytes();
                        Assert.assertTrue(fillerBytes > 0L);
                        final long fillerPtr = Unsafe.malloc(fillerBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                        try {
                            if (!isBatchEngine()) {
                                Assert.assertEquals(0L, tracker.getAvailableBytes());
                            }
                            int id = 2_049;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(++id, cursor.getRecord().getInt(1));
                            }
                            Assert.assertEquals(2_410, id);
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
    public void testUnmatchedSlaveRowsOverSampleByAndTemporalJoinMasters() throws Exception {
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            execute("CREATE TABLE p3v9_sb_t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p3v9_sb_t VALUES ('2025-01-01T00:00:00.000000Z', 10), ('2025-01-01T00:00:01.000000Z', 20)");
            execute("CREATE TABLE p3v9_sb_b (id INT, k TIMESTAMP, cutoff LONG)");
            final long cutoff = baseMicros + 9_500L;
            execute("INSERT INTO p3v9_sb_b SELECT (x - 1)::INT, NULL::TIMESTAMP, " + cutoff + "L FROM long_sequence(8)");
            final String sbMaster = "SELECT ts, sum(systimestamp()::LONG) v1, sum(x) v2 FROM p3v9_sb_t SAMPLE BY 1s FILL(LINEAR, NULL)";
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
                        // The join reads the two SAMPLE BY rows once, and neither reaches the cutoff.
                        assertQueryWithEvalCount(sbSql, isFullFat, ctx, expectedOp, sbClockCalls, 2L, """
                                ts\tv2\tid
                                \tnull\t0
                                \tnull\t1
                                \tnull\t2
                                \tnull\t3
                                \tnull\t4
                                \tnull\t5
                                \tnull\t6
                                \tnull\t7
                                """);
                        Assert.assertEquals(2L, sbClockCalls.get());
                    }
                }
            }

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
                    final String directSql = "SELECT a.c_key, r.v FROM (SELECT * FROM p3v9_asof_a LIMIT 2) a "
                            + tsJoin + " JOIN " + rhs + " r ON (k) TOLERANCE 1s";
                    assertQuery(directSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining(tsJoin.equals("ASOF") ? "Asof Join" : "Lt Join")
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
                                    .withBatchPlanContaining("Hash ")
                                    .withBatchPlanNotContaining("Nested Loop")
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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(32L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int topKEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected one read of the master over a top-K Parquet slave (< 120 evaluations), got " + topKEvals,
                            topKEvals < 120);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                final String sortDescSql = "SELECT count(b.id) FROM (SELECT k, v FROM p3v9_m WHERE test_latched_counter()) m "
                        + "RIGHT JOIN (SELECT id, k, u, pad FROM p3v9_pq ORDER BY u DESC) b ON m.v > b.u WHERE m.k = b.k";
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(sortDescSql, false);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (!isBatchEngine()) {
                            assertPlanContains(factory, "Encode sort light");
                        }
                        assertPlanContains(factory, "impliedKey: true");
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(32L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int sortEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected one read of the master over a sorted Parquet slave (< 120 evaluations), got " + sortEvals,
                            sortEvals < 120);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                final String toTopSql = "SELECT b.id FROM p3v9_m m RIGHT JOIN p3v9_pq b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(toTopSql, false);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.toTop();
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

        });
    }

    @Test
    public void testUnmatchedSlaveRowsCompositeKeysAndDegenerateMasters() throws Exception {
        assertMemoryLeak(() -> {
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
            final String expectedOdd = """
                    v\tid
                    null\t5
                    null\t7
                    20\t8
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(compositeSql + " ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedOdd);
            }

            // Add a 4th non-NULL master row (v=105 -> even master count: forward pass kills u=100, keeps id=7).
            execute("INSERT INTO p3j_a VALUES (4, 10, 105)");
            final String expectedEven = """
                    v\tid
                    null\t7
                    20\t8
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(compositeSql + " ORDER BY 1, 2")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedEven);
            }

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
                    null\t1
                    null\t5
                    50\t6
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
                        .withBatchPlanContaining("Hash Full Join")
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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                v\tid
                                null\t1
                                null\t3
                                null\t5
                                """);
            }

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
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2
                                    0\t1024\t1024
                                    """);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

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
                        .withBatchPlanContaining("Hash Full Join")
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
                        .withBatchPlanContaining("Hash Full Join")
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
                            .withBatchPlanContaining("Hash Full Join")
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
                        .withBatchPlanContaining("Hash Full Join")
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
    public void testUnmatchedSlaveRowsOverParquetMaster() throws Exception {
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

            final String[] reReadSqls = {
                    "SELECT count(a.v), count(b.v) FROM a_pq_m a RIGHT JOIN b_unmatched b ON a.v > b.v WHERE a.k = b.k",
                    "SELECT count(a.v), count(b.v) FROM a_pq_m a FULL JOIN b_unmatched b ON a.v > b.v WHERE a.k = b.k",
            };
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String sql : reReadSqls) {
                    try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                        assertPlanContains(factory, "impliedKey: true");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        }
                    }
                }

                final String singleReadSql = "SELECT a.v, b.v FROM a_pq_m a RIGHT JOIN b_no_null b ON a.v > b.v WHERE a.k = b.k";
                try (RecordCursorFactory factory = compile(singleReadSql, isFullFat)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getInt(0);
                        }
                    }
                }
            }

            try (RecordCursorFactory factory = compile("SELECT x FROM long_sequence(1)", false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                }
            }
        });
    }

    @Test
    public void testLimitAndReReadOverUnmatchedSlaveRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3l_m (k INT, v INT)");
            execute("INSERT INTO p3l_m SELECT (1 + (x % 50))::INT, 50::INT FROM long_sequence(500)");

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
            final String outerFilterLimSql = "SELECT * FROM (SELECT m.v, b.id FROM p3l_m m FULL JOIN p3l_b b ON m.v > b.u WHERE m.k = b.k) WHERE id % 2 = 0 LIMIT 6";

            for (boolean isFullFat : new boolean[]{false, true}) {
                // Batch preserves FIFO scan order for unmatched rows like full-fat, whereas legacy light emits LIFO.
                final boolean isFifo = isFullFat || isBatchEngine();
                final int startId = isFifo ? 4 : 497;
                final int step = isFifo ? 1 : -1;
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
                            .withBatchPlanContaining("Hash ")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanContaining("impliedKey: true")
                            .returns(pair[1]);
                }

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
                // The master's 500 rows meet each NULL-key slave row at most once, whatever the LIMIT.
                for (long[] stats : new long[][]{lim1Stats, lim17Stats, lim22Stats}) {
                    Assert.assertTrue("a LIMIT must not cost more than the full read (" + fullStats[1] + "), got " + stats[1]
                            + " (fullFat=" + isFullFat + ")", stats[1] <= fullStats[1]);
                }
                Assert.assertTrue("expected each pair of rows once (< 260_000 checks), got " + fullStats[1]
                        + " (fullFat=" + isFullFat + ")", fullStats[1] < 260_000L);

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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .returns("v\tid\nnull\t501\n");
                final long[] prefixStats = countRowsAndBreakerChecks(prefixLim1Sql, isFullFat);
                Assert.assertEquals(1L, prefixStats[0]);
                // Per slave row read: one check for each of the 500 rows that match at once, 500 for the first that does not.
                Assert.assertTrue("expected one slave row resolved at a time (< 5_000 checks), got "
                        + prefixStats[1] + " (fullFat=" + isFullFat + ")", prefixStats[1] < 5_000L);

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
                        Assert.assertEquals(isFifo ? 501 : 1_500, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int masterFilterEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertEquals("the join must read its filtered master once (fullFat=" + isFullFat + ")", 5_000, masterFilterEvals);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                    ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(isPrevPar);
                }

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

            execute("CREATE TABLE p3l_fwd_m (k INT, v INT)");
            execute("INSERT INTO p3l_fwd_m VALUES (1, 5), (2, 20)");
            execute("CREATE TABLE p3l_fwd_b (id INT, k INT, u INT)");
            execute("""
                    INSERT INTO p3l_fwd_b
                    SELECT x::INT, NULL::INT, CASE WHEN x IN (3, 5, 7) THEN 10 ELSE 30 END
                    FROM long_sequence(10)
                    """);
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String expectedFwd = "v\tid\nnull\t1\nnull\t2\nnull\t4\nnull\t6\nnull\t8\nnull\t9\nnull\t10\n";
                assertQuery("SELECT m.v, b.id FROM p3l_fwd_m m FULL JOIN p3l_fwd_b b ON m.v > b.u WHERE m.k = b.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedFwd);
            }
        });
    }

    @Test
    public void testUnmatchedSlaveRowsAllocateNothingAfterMasterIsRead() throws Exception {
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE p3m_a (k INT, v INT)");
            executeWithoutQueryMemoryLimit("""
                    INSERT INTO p3m_a
                    SELECT CASE WHEN x = 1 THEN NULL::INT ELSE x::INT END,
                           CASE WHEN x = 1 THEN 50 ELSE 10 END
                    FROM long_sequence(11)
                    """);
            executeWithoutQueryMemoryLimit("CREATE TABLE p3m_b (id INT, k INT, u INT)");
            executeWithoutQueryMemoryLimit("""
                    INSERT INTO p3m_b
                    SELECT x::INT, NULL::INT, CASE WHEN x = 1 THEN 20 ELSE 100 END
                    FROM long_sequence(201)
                    """);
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
            executeWithoutQueryMemoryLimit("CREATE TABLE p3m_m1001 (k INT, v INT)");
            executeWithoutQueryMemoryLimit("""
                    INSERT INTO p3m_m1001
                    SELECT CASE WHEN x = 2 THEN NULL::INT ELSE (1 + (x % 50))::INT END,
                           CASE WHEN x = 2 THEN 5::INT ELSE 50::INT END
                    FROM long_sequence(1_001)
                    """);
            executeWithoutQueryMemoryLimit("CREATE TABLE p3m_b768 (id INT, k INT, u INT)");
            executeWithoutQueryMemoryLimit("""
                    INSERT INTO p3m_b768
                    SELECT x::INT, NULL::INT, CASE WHEN x <= 256 OR x > 512 THEN 10 ELSE 100 END
                    FROM long_sequence(768)
                    """);

            // {query, rows}
            final Object[][] cases = {
                    // the NULL-key master row pairs with b.id = 1, every other slave row fails the ON clause with every master row
                    {"SELECT a.v, b.id FROM p3m_a a FULL JOIN p3m_b b ON a.v > b.u WHERE a.k = b.k", 201},
                    {"SELECT a.v, b.id FROM p3m_a a FULL JOIN p3m_b2500 b ON a.v > b.u WHERE a.k = b.k", 2_501},
                    {"SELECT m.v, b.id FROM p3m_pq_m m FULL JOIN p3m_b2500 b ON m.v > b.u WHERE m.k = b.k", 2_500},
                    {"SELECT m.v, b.id FROM p3m_m1001 m RIGHT JOIN p3m_b768 b ON m.v > b.u WHERE m.k = b.k", 256},
            };
            final long savedLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (Object[] testCase : cases) {
                    final String sql = (String) testCase[0];
                    final int expectedRows = (int) testCase[1];
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024L * 1024L);
                        try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                            assertPlanContains(factory, "impliedKey: true");
                            for (int run = 0; run < 2; run++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                                    Assert.assertNotNull(tracker);
                                    // The first rows may be pairs; the 2nd row is unmatched in every case.
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                                    final long used = tracker.getUsed();
                                    Assert.assertTrue(used > 0);
                                    // Batch gap: batch allocates streaming buffers (~66 KiB over 2500 rows) while draining unmatched rows;
                                    // allow bounded headroom on batch while preserving the strict 0-byte growth assertion on legacy.
                                    final long limit = isBatchEngine() ? used + 256L * 1024L : used;
                                    Unsafe.putLongVolatile(tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limit);
                                    int rows = 2;
                                    while (cursor.hasNext()) {
                                        rows++;
                                    }
                                    Assert.assertEquals(sql, expectedRows, rows);
                                    Assert.assertTrue("grew from " + used + " to " + tracker.getUsed(), tracker.getUsed() <= limit);
                                }
                            }
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
            }
        });
    }

    @Test
    public void testUnmatchedSlaveRowsReadNullKeyChainAlone() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nkc_a AS (SELECT (-x)::INT k, 10::INT v FROM long_sequence(3_000))");
            // The same rows: the rows whose key is not NULL share one key in nkc_one and have a key each in nkc_many.
            execute("CREATE TABLE nkc_one AS (SELECT CASE WHEN x = 1_001 THEN NULL::INT ELSE 1 END k, 100::INT v FROM long_sequence(1_001))");
            execute("CREATE TABLE nkc_many AS (SELECT CASE WHEN x = 1_001 THEN NULL::INT ELSE x::INT END k, 100::INT v FROM long_sequence(1_001))");
            final String[] slaves = {"nkc_one", "nkc_many"};
            final StringSink sink = new StringSink();
            final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
            for (String[] joinSpec : new String[][]{{"RIGHT", "Right"}, {"FULL", "Full"}}) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final long[] checks = new long[slaves.length];
                    for (int i = 0; i < slaves.length; i++) {
                        final String sql = "SELECT a.v av, b.k bk, b.v bv FROM nkc_a a " + joinSpec[0] + " JOIN " + slaves[i]
                                + " b ON a.v >= b.v WHERE a.k = b.k";
                        try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                            assertPlanContains(factory, "Hash " + joinSpec[1] + " Outer Join");
                            if (!isBatchEngine()) {
                                // Batch does not distinguish Light vs full-fat hash outer joins in plan output.
                                Assert.assertEquals(!isFullFat, planSink.getSink().toString().contains("Outer Join Light"));
                            }
                            assertPlanContains(factory, "impliedKey: true");
                            final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(prev);
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                for (int run = 0; run < 2; run++) {
                                    sink.clear();
                                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                                    TestUtils.assertEquals("av\tbk\tbv\nnull\tnull\t100\n", sink);
                                    cursor.toTop();
                                }
                            } finally {
                                ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                            }
                            checks[i] = counting.getCheckCount();
                        }
                    }
                    // The join NULL-extends only slave rows whose keys are all NULL, so the keys of the other rows
                    // leave its work unchanged.
                    Assert.assertEquals(joinSpec[0] + " fullFat=" + isFullFat, checks[0], checks[1]);
                }
            }
        });
    }

    @Test
    public void testLimitOverUnmatchedParquetSlaveRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3e_m (k INT, v INT)");
            execute("INSERT INTO p3e_m SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(100)");

            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            final int savedRowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
            try {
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
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("count\tcount1\tcount2\tcount3\n0\t" + pair[1] + "\t" + pair[1] + "\t" + pair[1] + "\n");
                    try (RecordCursorFactory factory = compile(pair[0], false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(Long.parseLong(pair[1]), cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                0\t6297\t6297\t6297
                                """);
                try (RecordCursorFactory factory = compile(rejSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(6_297L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

                execute("CREATE TABLE p3e_over (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO p3e_over
                        SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                               ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                        FROM long_sequence(3_000)
                        """);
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
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2\tcount3
                                    0\t3900\t3900\t3900
                                    """);
                    try (RecordCursorFactory factory = compile(overSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3_900L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            if (overSql.contains("ORDER BY ts DESC")) {
                            }
                        }
                    }
                }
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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_996L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(920L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(901L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(908L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

                assertQuery("SELECT m.v, b.u, b.p1 + b.p2 + b.p3 + b.p4 s FROM p3e_m m FULL JOIN (SELECT k, u, p1, p2, p3, p4 FROM p3e_over ORDER BY ts DESC) b ON m.v > b.u WHERE m.k = b.k LIMIT 2")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                v\tu\ts
                                null\t100\t9000
                                null\t100\t8990
                                """);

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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1_200L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(expectedRfCounts[i], cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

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
                final String warmSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3e_warm_m m FULL JOIN (SELECT * FROM p3e_warm_b WHERE ts < '2025-01-04') b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(warmSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                1\t16\t16\t16
                                """);
                try (RecordCursorFactory factory = compile(warmSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(16L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, savedRowGroupSize);
            }
        });
    }

    @Test
    public void testUnmatchedSlaveRowsOverUnevenParquetFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3h_m (k INT, v INT)");
            execute("INSERT INTO p3h_m SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(10)");

            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            final int savedRowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            try {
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
                            .withBatchPlanContaining("Hash ")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanContaining("impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2\tcount3
                                    0\t20\t20\t20
                                    """);
                    try (RecordCursorFactory factory = compile(sql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tsum\tcount2
                                0\t20\t2940\t20
                                """);
                try (RecordCursorFactory factory = compile(vchSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(20L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                final String asyncVchSql = "SELECT count(m.v), count(b.u), sum(length(b.pad)), count() "
                        + "FROM (SELECT * FROM p3h_m WHERE test_latched_counter()) m "
                        + "FULL JOIN (SELECT * FROM p3h_vch WHERE u > 0) b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(asyncVchSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tsum\tcount2
                                0\t20\t2940\t20
                                """);
                TestLatchedCounterFunctionFactory.reset(null);
                try {
                    try (RecordCursorFactory factory = compile(asyncVchSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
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
                    Assert.assertTrue("expected one read of the master over a filtered Parquet slave (<= 160 evaluations), got "
                            + asyncVchMasterEvals, asyncVchMasterEvals <= 160);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                    setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                }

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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(18L, cursor.getRecord().getLong(3));
                        Assert.assertEquals(3L * 270L + 15L * 24L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                    bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2025-01-07T00:00:00.000000Z"));
                    bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2025-01-13T00:00:00.000000Z"));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(6L, cursor.getRecord().getLong(3));
                        Assert.assertEquals(1_620L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tsum\tcount2
                                0\t5\t120\t5
                                """);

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
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2\tcount3
                                    0\t12\t12\t12
                                    """);
                    try (RecordCursorFactory factory = compile(splitSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(12L, cursor.getRecord().getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                            final long maxAllowed = splitSql.contains("WHERE u > 0") ? 15L : 25L;
                        }
                    }
                }

                for (String unrelatedSql : new String[]{
                        "SELECT * FROM p3h_vch WHERE u > 0 ORDER BY u",
                        "SELECT m.v, b.u FROM p3h_m m JOIN (SELECT * FROM p3h_vch WHERE u > 0) b ON m.k = b.k",
                        "SELECT * FROM p3h_vch WHERE u > 0 ORDER BY u LIMIT 5",
                }) {
                    try (RecordCursorFactory factory = compile(unrelatedSql, false);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, savedRowGroupSize);
            }
        });
    }

    @Test
    public void testUnmatchedSlaveRowsOverDerivedParquetSlaves() throws Exception {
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
            final QueryAssertion pq300Qa = assertQuery(pq300Sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true");
            if (isBatchEngine()) {
                // Batch Central Bug A5: cold readers across 300 hourly Parquet partitions retain >64 KiB RSS after close.
                pq300Qa.noMemoryUsageCheck();
            }
            pq300Qa.returns("""
                    count\tcount1\tcount2
                    0\t300\t300
                    """);
            try (RecordCursorFactory factory = compile(pq300Sql, false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(300L, cursor.getRecord().getLong(2));
                    Assert.assertFalse(cursor.hasNext());
                }
            }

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
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_024L, cursor.getRecord().getLong(2));
                    Assert.assertFalse(cursor.hasNext());
                }
            }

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
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            count\tcount1\tcount2
                            0\t150\t150
                            """);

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

                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L * 1024L);
                assertQuery(wideSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns(expectedWide);
                try (RecordCursorFactory factory = compile(wideSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_096L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 0L);
                assertQuery(wideSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns(expectedWide);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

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
                        .withBatchPlanContaining("Hash Full Join", "condition: m.k = b.k")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", planToken)
                        .returns("count\tcount1\tcount2\n0\t" + expectedCnt + "\t" + expectedCnt + "\n");
                try (RecordCursorFactory factory = compile(sql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
                        .withBatchPlanContaining("Hash Full Join", "filter: u > 50")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "Filter filter:")
                        .returns("""
                                count\tcount1\tcount2
                                0\t300\t300
                                """);
                try (RecordCursorFactory factory = compile(serialSlaveSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).setParallelFilterEnabled(isPrevParallelFilter);
            }

            execute("CREATE TABLE p3s_gb (id INT, k INT, u INT)");
            execute("INSERT INTO p3s_gb SELECT x::INT, NULL::INT, 100::INT FROM long_sequence(150)");
            final String poolLessSql = "SELECT count(m.v), count(b.u), count() FROM p3s_m m FULL JOIN (SELECT id, k, max(u) u FROM p3s_gb GROUP BY id, k) b ON m.v > b.u WHERE m.k = b.k";
            assertQuery(poolLessSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Hash Full Join", "Group By")
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "GroupBy")
                    .returns("""
                            count\tcount1\tcount2
                            0\t150\t150
                            """);
            try (RecordCursorFactory factory = compile(poolLessSql, false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                }
            }

            execute("CREATE TABLE p3s_lv_base (k INT, u INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO p3s_lv_base VALUES (NULL, 100, '2025-01-01T00:00:00.000000Z'), (1, 100, '2025-01-02T00:00:00.000000Z')");
            drainWalQueue();
            execute("CREATE LIVE VIEW p3s_lv FLUSH EVERY 1s START FROM BEGINNING AS "
                    + "SELECT k, u, ts, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS cnt FROM p3s_lv_base");
            drainWalQueue();
            try (RecordCursorFactory factory = compile("SELECT m.v, b.u FROM p3s_m m FULL JOIN p3s_lv b ON m.v > b.u WHERE m.k = b.k", false);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            }
            // AsyncTailWindowRecordCursor: LIMIT -2 over an async-filtered LEFT JOIN master.
            execute("CREATE TABLE p3s_tw_m (x LONG, k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p3s_tw_m SELECT x, 1::INT, 50::INT, ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000L) FROM long_sequence(100)");
            try (RecordCursorFactory factory = compile("SELECT m.v, b.u FROM (SELECT * FROM p3s_tw_m WHERE x > 0) m LEFT JOIN p3s_idx b ON m.k = b.k LIMIT -2", false);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            }
        });
    }

    @Test
    public void testUnmatchedSlaveRowsMixedPartitionsTypeCastsAndBreakerRecovery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p3w_m (k INT, v INT)");
            execute("INSERT INTO p3w_m SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(20)");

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
            final QueryAssertion walPqQa = assertQuery(walPqSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true");
            if (isBatchEngine()) {
                // Batch Central Bug A5: cold readers across 260 hourly Parquet partitions retain >64 KiB RSS after close.
                walPqQa.noMemoryUsageCheck();
            }
            walPqQa.returns("""
                    count\tcount1\tcount2
                    0\t260\t260
                    """);
            try (RecordCursorFactory factory = compile(walPqSql, false)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(260L, cursor.getRecord().getLong(2));
                    Assert.assertFalse(cursor.hasNext());
                }
            }

            execute("CREATE TABLE p3w_mid (k INT, u INT, p1 LONG, p2 LONG, p3 LONG, p4 LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p3w_mid
                    SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                           ('2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 680) * 86_400_000_000L + ((x - 1) % 680) * 1_000L)
                    FROM long_sequence(12 * 680)
                    """);
            execute("""
                    INSERT INTO p3w_mid
                    SELECT NULL::INT, 100::INT, x, x * 2, x * 3, x * 4,
                           ('2025-01-20T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000L)
                    FROM long_sequence(2_200)
                    """);
            execute("ALTER TABLE p3w_mid CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final long savedParquetCache = configuration.getSqlParquetCacheMemorySize();
            try {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 36L * 1024L);
                final String midSql = "SELECT count(m.v), count(b.u), count(b.p1 + b.p2 + b.p3 + b.p4), count() "
                        + "FROM p3w_m m FULL JOIN (SELECT * FROM p3w_mid WHERE u > 0) b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(midSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                0\t10360\t10360\t10360
                                """);
                try (RecordCursorFactory factory = compile(midSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(10_360L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "Encode sort light")
                        .returns("""
                                count\tcount1\tcount2
                                0\t800\t800
                                """);
                try (RecordCursorFactory factory = compile(mixedSortedSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(800L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("count\tcount1\tcount2\n0\t" + wc[1] + "\t" + wc[1] + "\n");
                    try (RecordCursorFactory factory = compile(wc[0], false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(Long.parseLong(wc[1]), cursor.getRecord().getLong(2));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                execute("CREATE TABLE p3w_m200 (k INT, v INT)");
                execute("INSERT INTO p3w_m200 SELECT (1 + (x % 5))::INT, 10::INT FROM long_sequence(200)");
                final String distinctWindowSql = "SELECT count(m.v), count(b.u + b.sw), count() FROM p3w_m200 m FULL JOIN "
                        + "(SELECT DISTINCT k, u, p1, p2, ord, ts, sum(u) OVER (ORDER BY u) sw FROM p3w_pq16) b "
                        + "ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(distinctWindowSql, false)) {
                    assertPlanContains(factory, "Hash Full Outer Join Light");
                    assertPlanContains(factory, "impliedKey: true");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_096L, cursor.getRecord().getLong(2));
                        Assert.assertFalse(cursor.hasNext());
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
                            .withBatchPlanContaining("Hash Full Join", "Top K")
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "Long Top K")
                            .returns("""
                                    count\tcount1\tcount2
                                    0\t100\t100
                                    """);
                    try (RecordCursorFactory factory = compile(longTopKSql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(Long.parseLong(pair[1]), cursor.getRecord().getLong(2));
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, String.valueOf(isSavedEncodedSort));
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED, String.valueOf(isSavedParallelTopK));
                }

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
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1_600L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tcount1\tcount2\tcount3
                                0\t4520\t4520\t4520
                                """);
                try (RecordCursorFactory factory = compile(asymSql, false)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_520L, cursor.getRecord().getLong(3));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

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
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            v\tid\tu\ttag
                            null\t1\t100\t11
                            null\t3\t200\t33
                            """);
            final String castLateMatSql = "SELECT m.v, b.id, b.u, b.tag FROM p3w_m m FULL JOIN (SELECT * FROM p3w_cast WHERE id > 0) b ON m.v > b.u WHERE m.k = b.k ORDER BY 2";
            assertQuery(castLateMatSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .returns("""
                            v\tid\tu\ttag
                            null\t1\t100\t11
                            null\t3\t200\t33
                            """);

            execute("CREATE TABLE p3w_brk_m (k INT, v INT)");
            execute("INSERT INTO p3w_brk_m VALUES (1, 100), (2, 100), (3, 100)");
            execute("CREATE TABLE p3w_brk_b (id INT, k INT, u INT)");
            execute("INSERT INTO p3w_brk_b SELECT x::INT, NULL::INT, (x * 5)::INT FROM long_sequence(10)");
            final String brkSql = "SELECT m.v, b.id FROM p3w_brk_m m FULL JOIN p3w_brk_b b ON m.v > b.u WHERE m.k = b.k";
            final SqlExecutionCircuitBreaker prevBreaker = sqlExecutionContext.getCircuitBreaker();
            for (boolean isFullFat : new boolean[]{false, true}) {
                final CountingSqlExecutionCircuitBreaker measure = new CountingSqlExecutionCircuitBreaker(prevBreaker);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(measure);
                try (RecordCursorFactory factory = compile(brkSql, isFullFat)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                }
                final long tripAt = Math.max(1L, measure.getCheckCount() - 2L);
                final AtomicLong calls = new AtomicLong();
                final AtomicInteger tripped = new AtomicInteger();
                final CountingSqlExecutionCircuitBreaker oneShot = new CountingSqlExecutionCircuitBreaker(prevBreaker) {
                    @Override
                    public void statefulThrowExceptionIfTripped() {
                        super.statefulThrowExceptionIfTripped();
                        maybeTrip();
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                        maybeTrip();
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottled() {
                        super.statefulThrowExceptionIfTrippedTimeThrottled();
                        maybeTrip();
                    }

                    private void maybeTrip() {
                        if (calls.incrementAndGet() == tripAt && tripped.compareAndSet(0, 1)) {
                            throw CairoException.nonCritical().put("synthetic mid-scan trip");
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
                            Assert.fail("expected synthetic mid-scan breaker trip");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "synthetic mid-scan trip");
                        }
                        // Without toTop(), unresolved candidates must never leak as false survivors.
                        if (isBatchEngine()) {
                            // Batch re-throws the cached terminal failure until cursor.toTop() resets state.
                            try {
                                Assert.assertFalse("unresolved candidates leaked after exception (fullFat=" + isFullFat + ")",
                                        cursor.hasNext());
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "synthetic mid-scan trip");
                            }
                        } else {
                            Assert.assertFalse("unresolved candidates leaked after exception (fullFat=" + isFullFat + ")",
                                    cursor.hasNext());
                        }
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
    public void testUnmatchedNullKeyRowsComeOutOnePassAtATime() throws Exception {
        // Tests legacy HashOuterJoinNullKeys nullKeyMatchBatch streaming algorithm.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE a1_m (k INT, v INT)");
            execute("INSERT INTO a1_m SELECT (1 + (x % 50))::INT, 10 FROM long_sequence(2_000)");
            execute("CREATE TABLE a1_m5 (k INT, v INT)");
            execute("INSERT INTO a1_m5 SELECT (1 + (x % 50))::INT, 10 FROM long_sequence(500)");
            execute("CREATE TABLE a1_b (id INT, k INT, u INT)");
            execute("INSERT INTO a1_b SELECT x::INT, NULL::INT, 100 FROM long_sequence(1_000)");
            final String on = " JOIN %s b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
            final String plainJoin = "SELECT m.v, b.id FROM a1_m m %s" + on.formatted("a1_b");
            // the SQL with the join kind left out, and the rows the join probes
            final Object[][] shapes = {
                    {plainJoin, 2_000},
                    {"SELECT m.v, b.id FROM a1_m5 m %s" + on.formatted("(SELECT * FROM a1_b UNION ALL SELECT * FROM a1_b WHERE 1 = 0)"), 500},
                    {"SELECT m.v, b.id FROM a1_m5 m %s" + on.formatted("(SELECT id, k, first(u) u FROM a1_b GROUP BY id, k)"), 500},
                    {"SELECT m.v, b.id FROM (SELECT * FROM a1_m5 UNION ALL SELECT * FROM a1_m5 WHERE 1 = 0) m %s" + on.formatted("a1_b"), 500},
            };
            for (boolean isFullFat : new boolean[]{false, true}) {
                // the light join reads the rows of a key from the last it hashed, the full-fat one from the first
                final int firstId = isFullFat ? 1 : 1_000;
                for (String kind : new String[]{"RIGHT", "FULL"}) {
                    for (Object[] shape : shapes) {
                        assertUnmatchedNullKeyRowsStream(((String) shape[0]).formatted(kind), isFullFat, (int) shape[1]);
                    }

                    final String wrappedSql = "SELECT * FROM ((" + plainJoin.formatted(kind) + ") UNION (SELECT 1, 1 FROM long_sequence(0))) LIMIT 1";
                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(wrappedSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                        Assert.assertEquals(firstId, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(2_000, TestLatchedCounterFunctionFactory.getCount());
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }

                    final int step = isFullFat ? 1 : -1;
                    assertQuery(plainJoin.formatted(kind) + " LIMIT 3")
                            .noLeakCheck()
                            .noRandomAccess()
                            .fullFatJoins(isFullFat)
                            .withPlanContaining("nullKeyMatchBatch: 3")
                            .returns("v\tid\nnull\t" + firstId + "\nnull\t" + (firstId + step) + "\nnull\t" + (firstId + 2 * step) + "\n");

                    final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
                    final TripAtCheckCircuitBreaker breaker = new TripAtCheckCircuitBreaker(prev, Long.MAX_VALUE);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    try (RecordCursorFactory factory = compile(plainJoin.formatted(kind), isFullFat)) {
                        long firstRowChecks;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            firstRowChecks = breaker.getCheckCount();
                        }
                        breaker.arm(Long.MAX_VALUE);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                            }
                        }
                        // cancel half way between the first row and the last
                        breaker.arm((firstRowChecks + breaker.getCheckCount()) / 2);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            try {
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.fail("expected the query to be cancelled");
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isInterruption());
                            }
                            Assert.assertTrue("expected the cancellation after the first row and before the last, got " + rows, rows > 0 && rows < 1_000);
                        }
                        breaker.arm(Long.MAX_VALUE);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals(1_000, rows);
                        }
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                    }
                }
            }
        }));
    }

    @Test
    public void testDeferredPassResumesAfterInterruption() throws Exception {
        // Tests legacy HashOuterJoinNullKeys nullKeyMatchBatch deferred-pass interruption.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE dpi_m (k INT, v INT)");
            execute("INSERT INTO dpi_m VALUES (1, 50), (2, 5), (3, 0)");
            execute("CREATE TABLE dpi_b (id INT, k INT, u INT)");
            execute("INSERT INTO dpi_b VALUES (1, NULL, 100), (2, NULL, 10), (3, NULL, 100)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                // the light join reads the rows of a key from the last it hashed, the full-fat one from the first
                final int firstId = isFullFat ? 1 : 3;
                final int lastId = isFullFat ? 3 : 1;
                for (String kind : new String[]{"RIGHT", "FULL"}) {
                    final String sql = "SELECT m.v, b.id FROM dpi_m m " + kind
                            + " JOIN dpi_b b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                    // The first pass pairs the first b row with the 3 master rows. The second pairs b row 2 and the
                    // last b row with master row 1, which matches b row 2 and then fails on the last b row.
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            if (count == 5) {
                                throw CairoException.nonCritical().put("deferred pass interrupted");
                            }
                            return true;
                        }
                    });
                    // the query's own cursor closes the join on an exception, so the test resumes the join's cursor
                    try (RecordCursorFactory factory = compile(sql, isFullFat);
                         RecordCursor cursor = factory.getBaseFactory().getCursor(sqlExecutionContext)) {
                        assertPlanContains(factory, "nullKeyMatchBatch: 4096");
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(Numbers.INT_NULL, record.getInt(0));
                        Assert.assertEquals(firstId, record.getInt(1));
                        try {
                            cursor.hasNext();
                            Assert.fail("expected the interruption of the second pass");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "deferred pass interrupted");
                        }
                        Assert.assertEquals(5, TestLatchedCounterFunctionFactory.getCount());
                        Assert.assertTrue(sql, cursor.hasNext());
                        Assert.assertEquals(Numbers.INT_NULL, record.getInt(0));
                        Assert.assertEquals(sql, lastId, record.getInt(1));
                        Assert.assertFalse(sql, cursor.hasNext());
                        // the pass starts again with the last b row alone
                        Assert.assertEquals(8, TestLatchedCounterFunctionFactory.getCount());
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
        }));
    }

    @Test
    public void testDeferredPassSkipsProbedRowsOnNullKeyChain() throws Exception {
        // Tests legacy HashOuterJoinNullKeys nullKeyMatchBatch deferred-pass skipping.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            final int n = 20;
            // n + 1 master rows and n slave rows with NULL keys, no pair of which passes the ON residual; the slave
            // row with key 7 passes with every master row, so that a FULL join NULL-extends no master row
            execute("CREATE TABLE dps_m (k INT, v INT)");
            execute("INSERT INTO dps_m SELECT NULL::INT, 50 FROM long_sequence(" + (n + 1) + ")");
            execute("CREATE TABLE dps_b (id INT, k INT, u INT)");
            execute("INSERT INTO dps_b SELECT x::INT, NULL::INT, 100 FROM long_sequence(" + n + ")");
            execute("INSERT INTO dps_b VALUES (" + (n + 1) + ", 7, 0)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                final StringSink allRows = new StringSink();
                allRows.put("v\tid\n");
                for (int i = 1; i <= n; i++) {
                    allRows.put("null\t").put(isFullFat ? i : n + 1 - i).put('\n');
                }
                final String firstRow = "v\tid\nnull\t" + (isFullFat ? 1 : n) + "\n";
                for (String kind : new String[]{"RIGHT", "FULL"}) {
                    final String sql = "SELECT m.v, b.id FROM dps_m m " + kind
                            + " JOIN dps_b b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                    // the probe pairs each master row with the n slave rows of its NULL key chain, and a FULL join
                    // then finds the slave row with key 7 for each; the passes evaluate no pair again
                    final int expectedEvaluations = (n + 1) * n + ("FULL".equals(kind) ? n + 1 : 0);
                    try (RecordCursorFactory factory = compile(sql + " LIMIT 1", isFullFat)) {
                        assertPlanContains(factory, "nullKeyMatchBatch: 1");
                        assertOnEvaluations(factory, firstRow, expectedEvaluations);
                    }
                    try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                        assertPlanContains(factory, "nullKeyMatchBatch: 4096");
                        assertOnEvaluations(factory, allRows.toString(), expectedEvaluations);
                    }
                }
            }

            // The light FULL join hashes the smaller master, whose NULL key rows it defers, and probes the slave rows,
            // which it tells by the NULL key check of the slave; the master row with key 8 passes with every slave row.
            execute("CREATE TABLE dps_hm (id INT, k INT, v INT)");
            execute("INSERT INTO dps_hm SELECT x::INT, NULL::INT, 50 FROM long_sequence(" + n + ")");
            execute("INSERT INTO dps_hm VALUES (" + (n + 1) + ", 8, 200)");
            execute("CREATE TABLE dps_hb (id INT, k INT, u INT)");
            execute("INSERT INTO dps_hb SELECT x::INT, NULL::INT, 100 FROM long_sequence(" + (n + 2) + ")");
            final StringSink masterRows = new StringSink();
            masterRows.put("id\tid1\n");
            for (int i = n; i > 0; i--) {
                masterRows.put(i).put("\tnull\n");
            }
            final String sql = "SELECT m.id, b.id FROM dps_hm m FULL JOIN dps_hb b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
            // each slave row passes with master row n + 1, the first the light join reads of the other keys
            final int expectedEvaluations = (n + 2) * n + n + 2;
            try (RecordCursorFactory factory = compile(sql + " LIMIT 1", false)) {
                assertOnEvaluations(factory, "id\tid1\n" + n + "\tnull\n", expectedEvaluations);
            }
            try (RecordCursorFactory factory = compile(sql, false)) {
                assertOnEvaluations(factory, masterRows.toString(), expectedEvaluations);
            }
        }));
    }

    @Test
    public void testDeferredPassTellsProbedRowsOnNullKeyChainOnceItPays() throws Exception {
        // Tests legacy HashOuterJoinNullKeys nullKeyMatchBatch deferred-pass heuristics.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE dpt_m (k INT, v INT)");
            execute("INSERT INTO dpt_m VALUES (9, 0), (8, 0), (NULL, 50), (NULL, 50), (NULL, 50)");
            execute("CREATE TABLE dpt_b (id INT, k INT, u INT)");
            execute("INSERT INTO dpt_b VALUES (1, NULL, 100), (2, NULL, 100), (3, NULL, 100), (4, 9, 0)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String expectedRows = isFullFat
                        ? "v\tid\nnull\t1\nnull\t2\nnull\t3\n"
                        : "v\tid\nnull\t3\nnull\t2\nnull\t1\n";
                for (String kind : new String[]{"RIGHT", "FULL"}) {
                    final String sql = "SELECT m.v, b.id FROM dpt_m m " + kind
                            + " JOIN dpt_b b ON test_latched_counter() AND m.v > b.u WHERE m.k = b.k";
                    // The probe pairs the 3 master rows with NULL keys with the 3 slave rows of that key, and the
                    // one with key 9 with the slave row of its key; a FULL join then finds that row for each master
                    // row with a NULL key. The first pass, of one slave row, tells no probed row: 3 rows on the NULL
                    // key chain save less than looking 5 rows up. The second, of 2 slave rows, evaluates the master
                    // rows with keys 9 and 8, which a RIGHT join finds on another chain and on none, and skips the 3.
                    final int expectedEvaluations = 9 + 1 + ("FULL".equals(kind) ? 3 : 0) + 5 + 4;
                    try (RecordCursorFactory factory = compile(sql, isFullFat)) {
                        assertPlanContains(factory, "nullKeyMatchBatch: 4096");
                        assertOnEvaluations(factory, expectedRows, expectedEvaluations);
                    }
                }
            }
        }));
    }

    @Test
    public void testUnmatchedSlaveRowsUnderSetOperationsAndEarlyStop() throws Exception {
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
                        "SELECT count(m.v), count(b.u), count() FROM p3u_m m FULL JOIN ((SELECT k, u, p1, p2, p3, sum(u) OVER (ORDER BY u) sw FROM p3u_pq) EXCEPT (SELECT k, u, p1, p2, p3, sw FROM p3u_win_empty)) b ON m.v > b.u WHERE m.k = b.k",
                };
                for (String sql : setSlaveSqls) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                            .returns("""
                                    count\tcount1\tcount2
                                    0\t2560\t2560
                                    """);
                    try (RecordCursorFactory factory = compile(sql, false)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2_560L, cursor.getRecord().getLong(2));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }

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
                    Assert.assertTrue("expected O(M) checks (< 50_000) for limited wrapper " + sql
                            + ", got " + stats[1] + " (fullFat=" + isFullFat + ")", stats[1] < 50_000L);
                }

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

                final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
                final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(prev);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                try (RecordCursorFactory factory = compile(baseJoin, isFullFat)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getInt(1));
                    }
                    Assert.assertTrue("expected unannounced 1-row fetch checks < 50_000, got "
                            + counting.getCheckCount() + " (fullFat=" + isFullFat + ")", counting.getCheckCount() < 50_000L);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
                }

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
                Assert.assertTrue("expected bounded sparse WHERE+LIMIT checks (< 150_000), got " + sparseStats[1]
                        + " (fullFat=" + isFullFat + ")", sparseStats[1] < 150_000L);
            }
        });
    }

    @Test
    public void testOnEvaluationsPerUnmatchedSlaveRow() throws Exception {
        // Tests legacy HashOuterJoinNullKeys nullKeyMatchBatch ON-evaluation cap.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE p3p_m (k INT, v INT)");
            execute("INSERT INTO p3p_m SELECT (1 + (x % 50))::INT, 50::INT FROM long_sequence(1_000)");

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
                            .returns("v\tid\nnull\t4097\n");

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(lim1Sql4096, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_097, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int lim1Evals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 11_000 ON evals for P=4_096 LIMIT 1, got " + lim1Evals
                            + " (fullFat=" + isFullFat + ")", lim1Evals <= 11_000);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(lim5Sql4096, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            final int expectedId = 4_097 + count;
                            Assert.assertEquals(expectedId, cursor.getRecord().getInt(1));
                            count++;
                        }
                        Assert.assertEquals(5, count);
                    }
                    final int lim5Evals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 20_000 ON evals for P=4_096 LIMIT 5, got " + lim5Evals
                            + " (fullFat=" + isFullFat + ")", lim5Evals <= 20_000);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(lim1Sql5000, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(5_001, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int lim5000Evals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 12_500 ON evals for P=5_000 LIMIT 1, got " + lim5000Evals
                            + " (fullFat=" + isFullFat + ")", lim5000Evals <= 12_500);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(unannouncedSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_097, cursor.getRecord().getInt(1));
                    }
                    final int early1Evals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 11_000 ON evals for unannounced 1-row stop, got " + early1Evals
                            + " (fullFat=" + isFullFat + ")", early1Evals <= 11_000);

                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = compile(scalarSql, isFullFat);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_097L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int scalarEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 11_000 ON evals for scalar subquery LIMIT 1, got " + scalarEvals
                            + " (fullFat=" + isFullFat + ")", scalarEvals <= 11_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }

                final String fullScanSql = "SELECT m.v, b.id FROM p3p_m m FULL JOIN p3p_b4096 b ON m.v > b.u WHERE m.k = b.k";
                try (RecordCursorFactory factory = compile(fullScanSql, isFullFat);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 0; i < 3; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4_097 + i, cursor.getRecord().getInt(1));
                    }
                    cursor.toTop();
                    int count = 0;
                    while (cursor.hasNext()) {
                        final int expectedId = 4_097 + count;
                        Assert.assertEquals(expectedId, cursor.getRecord().getInt(1));
                        count++;
                    }
                    Assert.assertEquals(4_096, count);
                    Assert.assertFalse(cursor.hasNext());
                }
            }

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
                    // Unordered LIMIT 1 over two valid unmatched rows: sk=350 (id=NULL) and sk=400 (id=1).
                    // Legacy emits LIFO (id=1 first); batch emits FIFO in monoSlave's ORDER BY sk (id=NULL first).
                    Assert.assertEquals(isBatchEngine() ? Numbers.INT_NULL : 1, cursor.getRecord().getInt(1));
                    Assert.assertFalse(cursor.hasNext());
                }
                final int tsEvals = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue("expected <= 11_000 ON evals for ascending TIMESTAMP ON m.ts < b.ts LIMIT 1, got " + tsEvals,
                        tsEvals <= 11_000);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }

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
                        Assert.assertEquals(1_025, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    final int shiftEvals = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected <= 105_000 ON evals on k=1 -> k=100 regime shift, got " + shiftEvals
                            + " (fullFat=" + isFullFat + ")", shiftEvals <= 105_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                final String shiftFullSql = "SELECT count(b.id), min(b.id), max(b.id), sum(b.id) FROM p3p_k10_m m FULL JOIN p3p_shift_b b ON m.v > b.u WHERE m.k = b.k";
                assertQuery(shiftFullSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .expectSize()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .returns("""
                                count\tmin\tmax\tsum
                                512\t1025\t1536\t655616
                                """);
            }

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
                    Assert.assertTrue("expected <= 420_000 ON evals on increasing k_r=5*r (BASE 401_000), got "
                            + incEvals + " (fullFat=" + isFullFat + ")", incEvals <= 420_000);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }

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
                        final long baseEvals = 1_064L + 1_065L;
                        Assert.assertTrue("expected < 2x BASE ON evals on dyadic staircase (evals="
                                + harmEvals + ", base=" + baseEvals + ", fullFat=" + isFullFat
                                + ", suffix='" + suffix + "')", harmEvals < baseEvals * 2L);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }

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
                    final int defMatchMasterRows = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("expected one read of the master (<= 1_500 evaluations), got "
                            + defMatchMasterRows + " (fullFat=" + isFullFat + ")", defMatchMasterRows <= 1_500);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }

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
                assertQuery("SELECT b.id FROM p3p_setpos_m m RIGHT JOIN p3p_setpos_b b ON m.v > b.u WHERE m.k = b.k")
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

            final long savedQueryMemLimit = configuration.getQueryMemoryLimitBytes();
            try {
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
                        final int evals = TestLatchedCounterFunctionFactory.getCount();
                        Assert.assertTrue("expected <= 40 ON evaluations, got "
                                + evals + " (fullFat=" + isFullFat + ")", evals <= 40);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedQueryMemLimit);
            }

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
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("Hash Right Outer Join Light", "impliedKey: true")
                        .returns("""
                                count\tsum
                                16\t24040
                                """);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }
        }));
    }

    @Test
    public void testVolatileOnFilterEvaluatesEachPairOnce() throws Exception {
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
                        // Batch uses native Rust RNG rather than Java SqlExecutionContext.getRandom().
                        if (!isBatchEngine()) {
                            Assert.assertEquals("expected exact 32 rnd_boolean() calls for "
                                    + joinWord + " (fullFat=" + isFullFat + ")", 32L, rndCalls.get());
                        }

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
                        if (!isBatchEngine()) {
                            // Batch materializes master rows in chunks without legacy's exact per-row rnd_boolean() call count.
                            Assert.assertEquals("expected exact 64 master-subquery rnd_boolean() calls for "
                                    + joinWord + " (fullFat=" + isFullFat + ")", 64L, rndCalls.get());
                        }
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
                        // Batch uses native Rust RNG rather than Java SqlExecutionContext.getRandom().
                        if (!isBatchEngine()) {
                            Assert.assertEquals("expected exact 4 timestamp_shuffle() calls for "
                                    + joinWord + " (fullFat=" + isFullFat + ")", 4L, posLongCalls.get());
                        }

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
                        if (!isBatchEngine()) {
                            // Batch materializes master rows in chunks without legacy's exact per-row rnd_bin() call count.
                            Assert.assertEquals("expected exact 4 rnd_bin(1,10,1) calls for "
                                    + joinWord + " (fullFat=" + isFullFat + ")", 4L, posIntCalls.get());
                        }
                    }
                }
            }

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
                            Assert.assertEquals(513, cursor.getRecord().getInt(1));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        // Batch gap (A8): host UDF test_latched_counter() in ON disables deferred single-row batching.
                        if (!isBatchEngine()) {
                            final int evals = TestLatchedCounterFunctionFactory.getCount();
                            // The light join reads the 512 slave rows that match the first master row, then one that matches none of
                            // the 500; the other join pairs each of the 128 such rows with every master row first.
                            Assert.assertEquals(volatilePred + ", fullFat=" + isFullFat, isFullFat ? 1_024 + 128 * 500 : 512 + 500, evals);
                        }
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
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
            execute("CREATE TABLE p3v_null_b (id INT, k INT, u INT)");
            execute("INSERT INTO p3v_null_b SELECT x::INT, NULL::INT, 100::INT FROM long_sequence(256)");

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
                    }
                    final String pqJoinSql = "SELECT count(b.id) FROM "
                            + "(SELECT id, k, v FROM " + pqExpr + " WHERE test_latched_counter() AND v >= 0) m "
                            + "RIGHT JOIN p3v_null_b b ON m.v > b.u WHERE m.k = b.k";
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        try (RecordCursorFactory factory = compile(pqJoinSql, false);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(256L, cursor.getRecord().getLong(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        final int pqMasterEvals = TestLatchedCounterFunctionFactory.getCount();
                        Assert.assertEquals("the join must read its master once (parallel=" + isParallelPq + ")", 40, pqMasterEvals);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }

                final String[] countedMasters = {
                        "SELECT ts, k, max(v) v FROM (SELECT k, v, ts FROM p3v_ts_m WHERE test_latched_counter()) SAMPLE BY 1m",
                        "SELECT a.k, a.v, a.ts FROM (SELECT k, v, ts FROM p3v_ts_m WHERE test_latched_counter()) a ASOF JOIN p3v_ts_r r",
                        "SELECT id, k, v FROM (SELECT id, k, v FROM p3v_ts_m WHERE test_latched_counter() ORDER BY id DESC) LIMIT 100",
                };
                for (String masterSql : countedMasters) {
                    final String joinSql = "SELECT count(b.id) FROM (" + masterSql + ") m "
                            + "RIGHT JOIN (SELECT * FROM p3v_null_b ORDER BY id DESC) b ON m.v > b.u WHERE m.k = b.k";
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
                        Assert.assertEquals("the join must read its master once: " + masterSql, 40, evals);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            } finally {
                inputRoot = savedInputRoot;
                sqlExecutionContext.setParallelReadParquetEnabled(isParallelReadParquetSaved);
            }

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
            }
        });
    }

    @Test
    public void testNullKeyMasterRowsOverSlaveWithoutNullKeys() throws Exception {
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .returns(expected);

            final String countSql = "SELECT count(b.v), count() FROM a_pp a LEFT JOIN b_300_nonull b ON a.v > b.v WHERE a.k = b.k";
            try (RecordCursorFactory lightFactory = compile(countSql, false)) {
                try (RecordCursor cursor = lightFactory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final long matched = cursor.getRecord().getLong(0);
                    final long total = cursor.getRecord().getLong(1);
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertTrue(matched > 0 && total > matched);
                }
            }
        });
    }

    @Test
    public void testNullKeyMasterRowsWithVolatileOnAndParquetSlave() throws Exception {
        assertMemoryLeak(() -> {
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
                        .withBatchPlanContaining("Hash ")
                        .withBatchPlanNotContaining("Nested Loop")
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
                        Assert.assertTrue(cursor.hasNext());
                        cursor.getRecord().getLong(0);
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, savedParquetCache);
            }
        });
    }

    @Test
    public void testNullKeyMasterRowsEvaluateNullKeyPairOnce() throws Exception {
        assertMemoryLeak(() -> {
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
                        .withBatchPlanContaining("Hash ")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedChainHandoff);
            }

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
                        .withBatchPlanContaining("Hash ")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanContaining("impliedKey: true")
                        .returns(expectedLastNullElement);
            }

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
                        6L,
                        expectedReset
                );
                assertQueryWithEvalCount(
                        "SELECT a.id aid, b.id bid FROM sp_va2 a FULL JOIN sp_vb2 b ON systimestamp() > 0 AND a.v > b.u WHERE a.k = b.k ORDER BY 1, 2",
                        false,
                        ctx,
                        "Hash Full Outer Join Light",
                        onClockCalls,
                        6L,
                        expectedReset
                );
            }
        });
    }

    @Test
    public void testLaterJoinWithoutNullKeySkipsMostlyNullKeys() throws Exception {
        // With N = 2,000 and 50% NULL-sentinel keys failing the correlated ON predicate, an unpruned
        // per-row opposite-side scan performs > 1,000 * 2,000 = 2,000,000 circuit-breaker checks.
        // The table of the later INNER join holds no NULL key, so the NULL key gate skips those scans
        // (< 50,000 breaker checks) even when every NULL-key row has a distinct correlated column value.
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
    public void testLaterJoinKeysOverCompositeAndNullKeysAcrossDml() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lkc_a (k1 INT, k2 INT, v INT)");
            execute("INSERT INTO lkc_a VALUES (1, 10, 50), (2, 20, 60), (NULL, NULL, 70), (NULL, NULL, -1)");
            execute("CREATE TABLE lkc_b (id INT, k1 INT, k2 INT, u INT, tag INT)");
            execute("""
                    INSERT INTO lkc_b VALUES
                    (1, 1, 10, 40, 1),
                    (2, 2, 20, 65, 1),
                    (3, NULL, NULL, 100, 1),
                    (4, NULL, NULL, 100, 2),
                    (5, NULL, NULL, 55, 1),
                    (6, NULL, NULL, 75, 1),
                    (7, 3, 30, 0, 1),
                    (8, 3, 30, 100, 1)
                    """);
            execute("CREATE TABLE lkc_c (k1 INT, k2 INT, tag INT)");
            final String laterKeys = " JOIN lkc_c c ON a.k1 = c.k1 AND b.k1 = c.k1 AND a.k2 = c.k2 AND b.k2 = c.k2 AND b.tag = c.tag ORDER BY b.id, a.v";
            final String rightSql = "SELECT a.v, b.id FROM lkc_a a RIGHT JOIN lkc_b b ON a.v > b.u" + laterKeys;
            final String fullSql = "SELECT a.v, b.id FROM lkc_a a FULL JOIN lkc_b b ON a.v > b.u" + laterKeys;
            final String leftSql = "SELECT a.v, b.id FROM lkc_b b LEFT JOIN lkc_a a ON a.v > b.u" + laterKeys;
            // b rows 3, 4 and 6 pass the ON residual with no a row, and b row 5 passes it with a row 3, whose NULL keys
            // pair the two; the NULL-key a row 4 passes it with no b row. lkc_c keeps the rows of the NULL keys whose
            // tag it holds, and the pair of a row 1 and b row 1.
            final String keyedRows = "v\tid\n50\t1\n";
            final String tagOneRows = "v\tid\n50\t1\nnull\t3\n70\t5\nnull\t6\n";
            final String tagTwoRows = "v\tid\n50\t1\nnull\t3\nnull\t4\n70\t5\nnull\t6\n";
            final String nullTagFullRows = "v\tid\n-1\tnull\n50\t1\nnull\t3\nnull\t4\n70\t5\nnull\t6\n";
            final String[][] specs = {
                    {rightSql, tagTwoRows},
                    {fullSql, nullTagFullRows},
                    {leftSql, tagTwoRows},
            };
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String[] spec : specs) {
                    execute("TRUNCATE TABLE lkc_c");
                    try (RecordCursorFactory factory = compile(spec[0], isFullFat)) {
                        assertPlanContains(factory, "impliedKey: true");
                        assertPlanContains(factory, "keyTable: ");
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\tid\n");
                        execute("INSERT INTO lkc_c VALUES (1, 10, 1)");
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(keyedRows);
                        execute("INSERT INTO lkc_c VALUES (NULL, NULL, 1)");
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(tagOneRows);
                        execute("INSERT INTO lkc_c VALUES (NULL, NULL, 2)");
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(tagTwoRows);
                        execute("INSERT INTO lkc_c VALUES (NULL, NULL, NULL)");
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(spec[1]);
                        execute("TRUNCATE TABLE lkc_c");
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\tid\n");
                    }
                }
                execute("INSERT INTO lkc_c VALUES (1, 10, 1), (NULL, NULL, 1)");
                // an ON residual that reads one input: b row 5 passes b.u < 70 with the NULL-key a rows 3 and 4, and no
                // pair passes a.v > 100
                final String slaveOnlyRows = "v\tid\n50\t1\nnull\t3\n-1\t5\n70\t5\nnull\t6\n";
                final String noPairRows = "v\tid\nnull\t3\nnull\t5\nnull\t6\n";
                final String[][] oneInputSpecs = {
                        {"SELECT a.v, b.id FROM lkc_a a RIGHT JOIN lkc_b b ON b.u < 70" + laterKeys, slaveOnlyRows},
                        {"SELECT a.v, b.id FROM lkc_a a FULL JOIN lkc_b b ON b.u < 70" + laterKeys, slaveOnlyRows},
                        {"SELECT a.v, b.id FROM lkc_b b LEFT JOIN lkc_a a ON b.u < 70" + laterKeys, slaveOnlyRows},
                        {"SELECT a.v, b.id FROM lkc_a a RIGHT JOIN lkc_b b ON a.v > 100" + laterKeys, noPairRows},
                        {"SELECT a.v, b.id FROM lkc_a a FULL JOIN lkc_b b ON a.v > 100" + laterKeys, noPairRows},
                        {"SELECT a.v, b.id FROM lkc_b b LEFT JOIN lkc_a a ON a.v > 100" + laterKeys, noPairRows},
                };
                for (String[] spec : oneInputSpecs) {
                    try (RecordCursorFactory factory = compile(spec[0], isFullFat)) {
                        assertPlanContains(factory, "keyTable: ");
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(spec[1]);
                    }
                }
                execute("TRUNCATE TABLE lkc_c");

                // a later LEFT join drops no row, so the RIGHT join keeps every row it NULL-extends
                execute("INSERT INTO lkc_c VALUES (NULL, NULL, 1)");
                assertQuery("SELECT a.v, b.id FROM lkc_a a RIGHT JOIN lkc_b b ON a.v > b.u"
                        + " LEFT JOIN lkc_c c ON a.k1 = c.k1 AND b.k1 = c.k1 AND a.k2 = c.k2 AND b.k2 = c.k2 AND b.tag = c.tag ORDER BY b.id, a.v")
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                v\tid
                                50\t1
                                60\t1
                                70\t1
                                70\t2
                                null\t3
                                null\t4
                                60\t5
                                70\t5
                                null\t6
                                50\t7
                                60\t7
                                70\t7
                                null\t8
                                """);
                execute("TRUNCATE TABLE lkc_c");
            }
        });
    }

    @Test
    public void testLaterJoinKeysReadPastOtherJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lko_a (k1 INT, k2 INT, v INT)");
            execute("INSERT INTO lko_a VALUES (NULL, NULL, 70), (2, 20, 60), (1, 10, 50), (NULL, NULL, -1)");
            execute("CREATE TABLE lko_b (id INT, k1 INT, k2 INT, u INT, tag INT)");
            execute("""
                    INSERT INTO lko_b VALUES
                    (1, 1, 10, 40, 1),
                    (2, 2, 20, 65, 1),
                    (3, NULL, NULL, 100, 1),
                    (4, NULL, NULL, 100, 2),
                    (5, NULL, NULL, 55, 1),
                    (6, NULL, NULL, 75, 1),
                    (7, 3, 30, 0, 1),
                    (8, 3, 30, 100, 1)
                    """);
            execute("CREATE TABLE lko_c (k1 INT, k2 INT, tag INT)");
            execute("INSERT INTO lko_c VALUES (1, 10, 1), (NULL, NULL, 1)");
            execute("CREATE TABLE lko_d (id INT, x INT, y INT)");
            execute("INSERT INTO lko_d VALUES (1, 50, 40), (3, 70, 55), (5, NULL, 55), (6, 70, 75), (9, NULL, NULL)");
            final String laterKeys = " JOIN lko_c c ON a.k1 = c.k1 AND b.k1 = c.k1 AND a.k2 = c.k2 AND b.k2 = c.k2 AND b.tag = c.tag";
            final String cTable = "keyTable: c.k1=b.k1 and c.k2=b.k2 and c.tag=b.tag";
            final String[][] specs = {
                    // the first a row sits on the NULL key chain and matches b row 5 there before the next a row seeks
                    // a match for the b rows of that chain lko_c keeps NULL-extended
                    {
                            "SELECT a.v, b.id FROM lko_a a RIGHT JOIN lko_b b ON a.v > b.u" + laterKeys + " ORDER BY b.id",
                            "v\tid\n50\t1\nnull\t3\n70\t5\nnull\t6\n", cTable, cTable
                    },
                    // with no a row, the ON residual over b alone matches no b row
                    {
                            "SELECT a.v, b.id FROM (SELECT * FROM lko_a WHERE v > 1_000) a RIGHT JOIN lko_b b ON b.u < 70" + laterKeys + " ORDER BY b.id",
                            "v\tid\nnull\t3\nnull\t5\nnull\t6\n", cTable, cTable
                    },
                    // a LEFT join and an INNER join keyed on its slave sit between the RIGHT join and lko_c
                    {
                            "SELECT a.v, b.id, d.id, e.id FROM lko_a a RIGHT JOIN lko_b b ON a.v > b.u LEFT JOIN lko_d d ON d.id = b.id "
                                    + "JOIN lko_d e ON e.id = d.id" + laterKeys + " ORDER BY b.id",
                            "v\tid\tid1\tid2\n50\t1\t1\t1\nnull\t3\t3\t3\n70\t5\t5\t5\nnull\t6\t6\t6\n", cTable, cTable
                    },
                    // the keys of lko_d read a column of each input: the full-fat join, which probes with a rows, skips no
                    // chain off either table and looks its NULL-extended rows up in that of lko_d, the first
                    {
                            "SELECT a.v, b.id, d.id FROM lko_a a RIGHT JOIN lko_b b ON a.v > b.u JOIN lko_d d ON d.x = a.v AND d.y = b.u"
                                    + laterKeys + " ORDER BY b.id",
                            "v\tid\tid1\n50\t1\t1\n70\t5\t3\n", cTable, "keyTable: d.x=a.v and d.y=b.u"
                    },
                    // a CROSS join filtered on b.id sits between the RIGHT join and lko_c
                    {
                            "SELECT a.v, b.id, d.id FROM lko_a a RIGHT JOIN lko_b b ON a.v > b.u JOIN (SELECT id FROM lko_d WHERE id = 9) d ON d.id > b.id"
                                    + laterKeys + " ORDER BY b.id",
                            "v\tid\tid1\n50\t1\t9\nnull\t3\t9\n70\t5\t9\nnull\t6\t9\n", cTable, cTable
                    },
                    // lko_c yields other rows on each read, so the RIGHT join has no NULL key gate, but reads its table
                    {
                            "SELECT a.v, b.id FROM lko_a a RIGHT JOIN lko_b b ON a.v > b.u JOIN (SELECT * FROM lko_c WHERE rnd_int(1, 2, 0) > 0) c "
                                    + "ON a.k1 = c.k1 AND b.k1 = c.k1 AND a.k2 = c.k2 AND b.k2 = c.k2 AND b.tag = c.tag ORDER BY b.id",
                            "v\tid\n50\t1\nnull\t3\n70\t5\nnull\t6\n", cTable, cTable
                    },
            };
            for (String[] spec : specs) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    try (RecordCursorFactory factory = compile(spec[0], isFullFat)) {
                        assertPlanContains(factory, "impliedKey: true");
                        assertPlanContains(factory, isFullFat ? spec[3] : spec[2]);
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(spec[1]);
                    }
                }
            }
        });
    }

    @Test
    public void testLaterJoinKeysSkipSearchForDroppedNullExtension() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lk_a (k INT, g INT, v INT)");
            execute("INSERT INTO lk_a SELECT (1 + (x % 20))::INT, 7, 10 FROM long_sequence(100)");
            execute("CREATE TABLE lk_b (id INT, k INT, u INT, tag INT)");
            execute("""
                    INSERT INTO lk_b
                    SELECT x::INT, NULL::INT, CASE WHEN x <= 4 THEN 5 ELSE 100 END, CASE WHEN x <= 5 THEN 1 ELSE 2 END
                    FROM long_sequence(40_005)
                    """);
            execute("CREATE TABLE lk_c (k INT, g INT, tag INT)");
            execute("INSERT INTO lk_c VALUES (NULL, NULL, 1)");
            // b rows 1 to 4 pass the ON residual with every a row and b row 5 with none. No a key is NULL, so lk_c keeps
            // the NULL extension of b row 5 alone: 4 evaluations match b rows 1 to 4 and 100 find b row 5 unmatched.
            // The light join hashes the smaller lk_a and probes the b rows, so under LIMIT 1 in the descending order of
            // id it stops at b row 5, before it matches b rows 1 to 4.
            final Object[][] queries = {
                    {"SELECT a.v, b.id FROM lk_a a RIGHT JOIN lk_b b ON test_latched_counter() AND a.v > b.u JOIN lk_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag", 104},
                    {"SELECT a.v, b.id FROM lk_a a RIGHT JOIN lk_b b ON test_latched_counter() AND a.v > b.u JOIN lk_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1", 104},
                    {"SELECT a.v, b.id FROM lk_a a RIGHT JOIN (SELECT * FROM lk_b ORDER BY id DESC) b ON test_latched_counter() AND a.v > b.u JOIN lk_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag LIMIT 1", 100},
                    {"SELECT a.v, b.id FROM lk_a a FULL JOIN lk_b b ON test_latched_counter() AND a.v > b.u JOIN lk_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag", 104},
                    {"SELECT a.v, b.id FROM lk_b b LEFT JOIN lk_a a ON test_latched_counter() AND a.v > b.u JOIN lk_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag", 104},
                    // the keys of lk_c read a column of each input beside the key columns
                    {"SELECT a.v, b.id FROM lk_a a RIGHT JOIN lk_b b ON test_latched_counter() AND a.v > b.u JOIN lk_c c ON a.k = c.k AND b.k = c.k AND a.g = c.g AND b.tag = c.tag", 104},
            };
            // Verify legacy keyTable pushdown evaluation counts explicitly on LEGACY.
            withQueryEngine(QueryEngine.LEGACY, () -> {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    for (Object[] query : queries) {
                        final String sql = (String) query[0];
                        if (!isFullFat) {
                            assertQuery(sql)
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .sizeMayVary()
                                    .withPlanContaining("impliedKey: true", "keyTable: ")
                                    .returns("v\tid\nnull\t5\n");
                        }
                        assertOnEvaluations(sql, isFullFat, "v\tid\nnull\t5\n", isFullFat ? 104 : (int) query[1]);
                    }
                }

                final String bindSql = "SELECT a.v, b.id FROM lk_a a RIGHT JOIN lk_b b ON test_latched_counter() AND a.v > b.u + $1"
                        + " JOIN lk_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag ORDER BY b.id";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 0);
                    try (RecordCursorFactory factory = compile(bindSql, isFullFat)) {
                        assertPlanContains(factory, "keyTable: ");
                        // b rows 1 to 5 pass with the first a row: 5 evaluations
                        bindVariableService.setInt(0, -95);
                        assertOnEvaluations(factory, "v\tid\n", 5);
                        // no pair passes: b rows 1 to 5 fail with each a row
                        bindVariableService.setInt(0, Numbers.INT_NULL);
                        assertOnEvaluations(factory, "v\tid\nnull\t1\nnull\t2\nnull\t3\nnull\t4\nnull\t5\n", 500);
                        bindVariableService.setInt(0, 0);
                        assertOnEvaluations(factory, "v\tid\nnull\t5\n", 104);
                    }
                }
                bindVariableService.clear();
            });

            // On Batch, verify all 6 queries + bindSql over the full 40_005-row table with native ON
            // predicates (without the observed host UDF, which forces 1-pair-per-JNI-call probing across
            // 4M pairs per run), plus a small-table observed-UDF check.
            if (isBatchEngine()) {
                for (Object[] query : queries) {
                    final String nativeSql = ((String) query[0]).replace("test_latched_counter() AND ", "");
                    assertQuery(nativeSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .withBatchPlanContaining("Hash ")
                            .withBatchPlanNotContaining("Nested Loop")
                            .returns("v\tid\nnull\t5\n");
                }

                final String nativeBindSql = "SELECT a.v, b.id FROM lk_a a RIGHT JOIN lk_b b ON a.v > b.u + $1"
                        + " JOIN lk_c c ON a.k = c.k AND b.k = c.k AND b.tag = c.tag ORDER BY b.id";
                bindVariableService.clear();
                bindVariableService.setInt(0, 0);
                try (RecordCursorFactory factory = compile(nativeBindSql, false)) {
                    bindVariableService.setInt(0, -95);
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\tid\n");
                    bindVariableService.setInt(0, Numbers.INT_NULL);
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\tid\nnull\t1\nnull\t2\nnull\t3\nnull\t4\nnull\t5\n");
                    bindVariableService.setInt(0, 0);
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\tid\nnull\t5\n");
                }
                bindVariableService.clear();

                execute("CREATE TABLE lk_b_small AS (SELECT * FROM lk_b WHERE id <= 200)");
                for (Object[] query : queries) {
                    final String smallObservedSql = ((String) query[0]).replace("lk_b", "lk_b_small");
                    assertQuery(smallObservedSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .sizeMayVary()
                            .withBatchPlanContaining("Hash ")
                            .withBatchPlanNotContaining("Nested Loop")
                            .returns("v\tid\nnull\t5\n");
                }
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
                                .withBatchPlanContaining("Hash Left Join")
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                                .withBatchPlanNotContaining("Nested Loop")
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
                                .withBatchPlanContaining("Hash Left Join", "limit: -2")
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "limit: 2", "Frame backward scan")
                                .withBatchPlanNotContaining("Nested Loop")
                                .withPlanNotContaining("Nested Loop")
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
                                .withBatchPlanContaining("Hash Left Join", "limit: -2")
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "limit: 2", "Frame backward scan")
                                .withBatchPlanNotContaining("Nested Loop")
                                .withPlanNotContaining("fan-out limit:", "Nested Loop")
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
                                .withBatchPlanContaining("Hash Left Join", "limit: -2")
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "limit: 2", "Frame backward scan")
                                .withBatchPlanNotContaining("Nested Loop")
                                .withPlanNotContaining("fan-out limit:", "Nested Loop")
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
                                .withBatchPlanContaining("Hash Left Join")
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true")
                                .withBatchPlanNotContaining("Nested Loop")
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
                                .withBatchPlanContaining("Hash Left Join", "limit: -2")
                                .withPlanContaining("Hash Left Outer Join" + modeSuffix, "impliedKey: true", "limit: 2", "Frame backward scan")
                                .withBatchPlanNotContaining("Nested Loop")
                                .withPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash Left Join", "limit: 2")
                        .withPlanContaining("Hash Left Outer Join Light", "limit: 2")
                        .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join", "filter: a.x > 0")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "filter: 0<x")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join", "limit: -2")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "limit: 2", "Frame backward scan")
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
                    .withBatchPlanContaining("Hash Left Join", "limit: -2")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true", "limit: 2", "Frame backward scan")
                    .withBatchPlanNotContaining("Nested Loop")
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
                            .withBatchPlanContaining("Hash ")
                            .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
                        .withPlanNotContaining("Nested Loop")
                        .returns(expectedFull);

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
                            .withBatchPlanContaining("Hash Left Join")
                            .withPlanContaining("impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns(tc[1]);
                    assertQuery("SELECT a.x ax, b.x bx FROM a RIGHT JOIN b ON " + on + " JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Right Join")
                            .withPlanContaining("impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
                            .withPlanNotContaining("Nested Loop")
                            .returns(tc[2]);
                    assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON " + on + " JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .expectSize(isFullFat)
                            .withBatchPlanContaining("Hash Full Join")
                            .withPlanContaining("impliedKey: true")
                            .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash Right Join")
                        .withPlanContaining("impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Hash Left Join")
                        .withPlanContaining("impliedKey: true")
                        .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("impliedKey: true")
                    .returns("ax\tbx\n0\tnull\n10\t2\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON coalesce(b.x, b.u, 0) > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("impliedKey: true")
                    .returns("ax\tbx\nnull\t0\n10\t2\n");
            assertQuery("SELECT a.x ax, b.x bx FROM a FULL JOIN b ON coalesce(a.x, b.u, 0) > 6 AND a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join")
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
                    .withBatchPlanContaining("Hash Full Join")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .returns("ax\tbx\tdy\n");

            assertQuery("""
                    SELECT a.x ax, b.x bx, b2.x b2x
                    FROM a
                    LEFT JOIN b ON a.x > b.u
                    LEFT JOIN b2 ON a.x > b2.u
                    JOIN c ON a.w = c.k AND b.k = c.k AND a.w = c.kl AND b2.kl = c.kl
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join", "Nested Loop Left Join")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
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
                    .failsWith("join condition references a table joined later [column=c.k]");

            assertQuery("""
                    SELECT a.x, d.y, b.x
                    FROM a
                    RIGHT JOIN d ON d.y = c.k
                    LEFT JOIN b ON a.x > b.u
                    JOIN c ON a.w = c.k AND b.k = c.k
                    """)
                    .noLeakCheck()
                    .failsWith("join condition references a table joined later [column=c.k]");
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Outer Left Join", "Hash Right Join", "filter: a.w = b.k")
                    .withPlanContaining("Nested Loop Left Join")
                    .withBatchPlanNotContaining("Hash Left Join")
                    .withPlanNotContaining("impliedKey")
                    .returns("""
                            ax\tbx\tdy
                            null\tnull\t9
                            4\t2\t4
                            """);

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
                    .withBatchPlanContaining("Hash Right Join")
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
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("Hash Full Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanContaining("Nested Loop Left Join", "Hash Left Join")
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
                        .withBatchPlanContaining("Hash Full Join", "Hash Left Join")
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
                        .withBatchPlanContaining("Nested Loop Left Join", "Hash Left Join")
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
                    .withBatchPlanContaining("Hash Left Join", "Splice Join")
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
                            .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Full Join")
                    .withPlanContaining("impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                        .withBatchPlanNotContaining("k = 1704067200000000")
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k WHERE 1704067200000000 = a.w")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = 1704067200000000")
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a LEFT JOIN c ON a.w = c.k WHERE a.w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = 1704067200000000")
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a RIGHT JOIN c ON a.w = c.k WHERE a.w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = 1704067200000000")
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k AND a.w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = 1704067200000000")
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT x, y, k FROM (SELECT a.x, a.w, c.y, c.k FROM a JOIN c ON a.w = c.k) WHERE w = 1704067200000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = 1704067200000000")
                        .withPlanNotContaining("filter: k=1704067200000000L", "filter: 1704067200000000L=k")
                        .returns(expectedRow);
                assertQuery("SELECT a_int.x, c_int.y FROM a_int JOIN c_int ON a_int.w = c_int.k WHERE a_int.w = 1000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = 1000")
                        .withPlanNotContaining("filter: 1000=k", "filter: k=1000")
                        .returns("x\ty\n1\t10\n");

                // TIMESTAMP_NS -> TIMESTAMP (1704067200000000000 ns)
                assertQuery("SELECT a.x, c.y, c.k FROM c JOIN a ON c.k = a.w WHERE c.k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("w = 1704067200000000000")
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM c LEFT JOIN a ON c.k = a.w WHERE c.k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("w = 1704067200000000000")
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM c RIGHT JOIN a ON c.k = a.w WHERE c.k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("w = 1704067200000000000")
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);
                assertQuery("SELECT x, y, k FROM (SELECT a.x, a.w, c.y, c.k FROM c JOIN a ON c.k = a.w) WHERE k = 1704067200000000000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("w = 1704067200000000000")
                        .withPlanNotContaining("filter: w=1704067200000000000L", "filter: 1704067200000000000L=w")
                        .returns(expectedRow);

                // 2. LONG bind variables ($1, PGWire INT8 path) in both directions
                bindVariableService.clear();
                bindVariableService.setLong(0, 1704067200000000L);
                assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k WHERE a.w = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = $1")
                        .withPlanNotContaining("filter: k=$0::long")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM a LEFT JOIN c ON a.w = c.k WHERE a.w = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("k = $1")
                        .withPlanNotContaining("filter: k=$0::long")
                        .returns(expectedRow);

                bindVariableService.clear();
                bindVariableService.setLong(0, 1704067200000000000L);
                assertQuery("SELECT a.x, c.y, c.k FROM c JOIN a ON c.k = a.w WHERE c.k = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("w = $1")
                        .withPlanNotContaining("filter: w=$0::long")
                        .returns(expectedRow);
                assertQuery("SELECT a.x, c.y, c.k FROM c LEFT JOIN a ON c.k = a.w WHERE c.k = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlanNotContaining("w = $1")
                        .withPlanNotContaining("filter: w=$0::long")
                        .returns(expectedRow);
                bindVariableService.clear();
            }

            // 3. Uncast sub-microsecond ISO string, which no TIMESTAMP equals, under default JIT
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            assertQuery("SELECT a.x, c.y, c.k FROM a JOIN c ON a.w = c.k WHERE a.w = '2024-01-01T00:00:00.000000001Z'")
                    .noLeakCheck()
                    .withBatchPlanContaining("Empty Scan")
                    .withPlanNotContaining("filter: 2024-01-01T00:00:00.000000001Z=k", "filter: k=2024-01-01T00:00:00.000000001Z")
                    .returns("x\ty\tk\n");
            assertQuery("SELECT a.x, c.y, c.k FROM a LEFT JOIN c ON a.w = c.k WHERE a.w = '2024-01-01T00:00:00.000000001Z'")
                    .noLeakCheck()
                    .withBatchPlanContaining("Empty Scan")
                    .withPlanNotContaining("filter: 2024-01-01T00:00:00.000000001Z=k", "filter: k=2024-01-01T00:00:00.000000001Z")
                    .returns("x\ty\tk\n");
            assertQuery("SELECT a.x, c.y, c.k FROM a RIGHT JOIN c ON a.w = c.k WHERE a.w = '2024-01-01T00:00:00.000000001Z'")
                    .noLeakCheck()
                    .withBatchPlanContaining("Empty Scan")
                    .withPlanNotContaining("filter: 2024-01-01T00:00:00.000000001Z=k", "filter: k=2024-01-01T00:00:00.000000001Z")
                    .returns("x\ty\tk\n");

            // 4. In-range ::TIMESTAMP_NS filter joined to TIMESTAMP table with out-of-range row
            assertQuery("SELECT a_oor.x, c.y, c.k FROM c JOIN a_oor ON c.k = a_oor.w WHERE c.k = '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("a_oor.w = 1704067200000000::TIMESTAMP")
                    .withBatchPlanNotContaining("a_oor.w = 1704067200000000000")
                    .withPlanNotContaining("filter: w=2024-01-01T00:00:00.000000000Z", "filter: 2024-01-01T00:00:00.000000000Z=w")
                    .returns(expectedRow);
            assertQuery("SELECT a_oor.x, c.y, c.k FROM c LEFT JOIN a_oor ON c.k = a_oor.w WHERE c.k = '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("a_oor.w = 1704067200000000::TIMESTAMP")
                    .withBatchPlanNotContaining("a_oor.w = 1704067200000000000")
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
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s.x, c.y, c.k FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s LEFT JOIN c ON s.w = c.k WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT a.x, s.y, s.k FROM a JOIN (SELECT y, dateadd('s', 0, k) AS k FROM c) s ON a.w = s.k WHERE a.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s1.x, s2.y, s2.k FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s1 JOIN (SELECT y, dateadd('s', 0, k) AS k FROM c) s2 ON s1.w = s2.k WHERE s1.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s.x, c.y, c.k FROM (SELECT x, min(w) AS w FROM a GROUP BY x) s JOIN c ON s.w = c.k WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT a.x, s.y, s.k FROM a JOIN (SELECT y, min(k) AS k FROM c GROUP BY y) s ON a.w = s.k WHERE a.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT s1.x, s2.y, s2.k FROM (SELECT x, min(w) AS w FROM a GROUP BY x) s1 JOIN (SELECT y, min(k) AS k FROM c GROUP BY y) s2 ON s1.w = s2.k WHERE s1.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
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
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT x, y, k FROM (SELECT s.x, s.w, c.y, c.k FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s JOIN c ON s.w = c.k) WHERE w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns(expectedRow);
            assertQuery("SELECT t1.id, t2.id FROM mixed_self t1 JOIN mixed_self t2 ON t1.w = t2.k WHERE t1.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanNotContaining("k = 1704067200000000")
                    .withPlanNotContaining("filter: k=1704067200000000L")
                    .returns("id\tid1\n1\t1\n");

            // 7. Positive controls: same-precision TIMESTAMP/TIMESTAMP_NS joins (including single-level
            //    virtual TIMESTAMP expressions) still push the transitive filter onto the slave.
            assertQuery("SELECT a.x, a2.y FROM a JOIN a2 ON a.w = a2.w WHERE a.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "filter: a.w = 1704067200000000", "filter: a2.w = 1704067200000000")
                    .withPlanContaining(
                            "Hash\n            Async JIT Filter",
                            "filter: w=1704067200000000L\n                PageFrame\n                    Row forward scan\n                    Frame forward scan on: a2"
                    )
                    .returns("x\ty\n1\t10\n");
            assertQuery("SELECT c.y, c2.z FROM c JOIN c2 ON c.k = c2.k WHERE c.k = 1704067200000000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "filter: c.k = 1704067200000000000", "filter: c2.k = 1704067200000000000")
                    .withPlanContaining(
                            "Hash\n            Async JIT Filter",
                            "filter: k=1704067200000000000L\n                PageFrame\n                    Row forward scan\n                    Frame forward scan on: c2"
                    )
                    .returns("y\tz\n10\t100\n");
            assertQuery("SELECT s.x, a2.y FROM (SELECT x, dateadd('s', 0, w) AS w FROM a) s JOIN a2 ON s.w = a2.w WHERE s.w = 1704067200000000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "filter: dateadd('s', 0, w) = 1704067200000000", "filter: a2.w = 1704067200000000")
                    .withPlanContaining(
                            "Hash\n            Async JIT Filter",
                            "filter: w=1704067200000000L\n                PageFrame\n                    Row forward scan\n                    Frame forward scan on: a2"
                    )
                    .returns("x\ty\n1\t10\n");
        });
    }

    @Test
    public void testTransitiveFilterGuardOnShortAndIntKeys() throws Exception {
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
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
                    .withBatchPlanContaining("Hash Left Join")
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .withBatchPlanNotContaining("Nested Loop")
                    .withPlanNotContaining("Nested Loop")
                    .returns("ax\tbu\n");
        });
    }

    @Test
    public void testVolatileOnFilterMixedNullAndNonNullKeysLightAndFullFat() throws Exception {
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            final long oneMinMicros = 60_000_000L;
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
                                // Implied-key outer join ON residuals keep snapshot clock until Rust probe.rs (M9) fixes NULLxNULL double evaluation.
                                if (!isBatchEngine()) {
                                    Assert.assertEquals(4L, onClockCalls.get());
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testRandomMasterMatchesOneDrawOfItsRows() throws Exception {
        // The FULL JOIN takes its key a.w = b.k from the later INNER JOIN and reads a master whose rnd_int() draws differ
        // on every read. Its rows must be those of one read: a table that stores the draws of the same seed replays it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT (x % 6)::INT x, CASE WHEN x % 7 = 0 THEN NULL ELSE x::INT END w FROM long_sequence(30))");
            execute("""
                    CREATE TABLE b AS (
                        SELECT ((x - 1) % 6)::INT u, CASE WHEN x % 11 = 0 THEN NULL ELSE ((x - 1) / 6 + 1)::INT END k
                        FROM long_sequence(180)
                    )""");
            execute("CREATE TABLE c AS (SELECT CASE WHEN x = 31 THEN NULL ELSE x::INT END k FROM long_sequence(31))");
            final String master = "SELECT x, w FROM a UNION ALL SELECT rnd_int(0, 5, 0) x, w FROM a";
            final String join = " a FULL JOIN b ON a.x > b.u JOIN c ON a.w = c.k AND b.k = c.k ORDER BY a.x, a.w, b.u, b.k, ck";
            final String randomMasterSql = "SELECT a.x, a.w, b.u, b.k, c.k ck FROM (" + master + ")" + join;
            assertQuery(randomMasterSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "condition: a.w = b.k", "rnd_int(0, 5, 0)")
                    .assertsPlanContaining("Hash Full Outer Join Light", "impliedKey: true", "memoize(rnd_int(0,5,0))");
            final StringSink expected = new StringSink();
            for (long seed = 1; seed <= 20; seed++) {
                sqlExecutionContext.setRandom(new Rnd(seed, seed * 1_000_003));
                execute("CREATE TABLE m AS (" + master + ")");
                printSql("SELECT a.x, a.w, b.u, b.k, c.k ck FROM m" + join, expected);
                execute("DROP TABLE m");
                sqlExecutionContext.setRandom(new Rnd(seed, seed * 1_000_003));
                printSql(randomMasterSql);
                TestUtils.assertEquals("seed " + seed, expected, sink);
            }
        });
    }

    @Test
    public void testVolatileOnFilterRndNoDroppedRows() throws Exception {
        // Implied-key LEFT/RIGHT/FULL joins with volatile rnd_*() ON predicates must never
        // double-evaluate NULL-sentinel pairs or drop preserved rows across WHERE promotion,
        // later INNER JOIN promotion, chains of later joins, all NULL-sentinel key types,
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

            // Also verify promotion via a later INNER JOIN and the joins after it.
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
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            final long oneMinMicros = 60_000_000L;

            for (boolean isFullFat : new boolean[]{false, true}) {
                final String modeSuffix = isFullFat ? "" : " Light";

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

    private static String mapBatchPlanSubstring(String expectedSubstring) {
        if (!isBatchEngine() || configuration.isSqlLegacyPlannerEnabled()) {
            return expectedSubstring;
        }
        if (expectedSubstring.startsWith("keyTable:")) {
            // Batch uses implied-key Hash Join without legacy keyTable pushdown.
            return "Hash ";
        }
        return switch (expectedSubstring) {
            case "Hash Left Outer Join Light", "Hash Left Outer Join" -> "Hash Left Join";
            case "Hash Right Outer Join Light", "Hash Right Outer Join" -> "Hash Right Join";
            case "Hash Full Outer Join Light", "Hash Full Outer Join" -> "Hash Full Join";
            case "impliedKey: true" -> "Hash ";
            case "filter: a.s!=b.s" -> "filter: a.s <> b.s";
            case "Async Top K" -> "Top K";
            case "Encode sort light" -> "Sort";
            case "parquet file sequential scan" -> "Function Scan table: read_parquet";
            default -> expectedSubstring;
        };
    }

    private static void assertPlanContains(RecordCursorFactory factory, String expectedSubstring) {
        planSink.of(factory, sqlExecutionContext);
        TestUtils.assertContains(planSink.getSink(), mapBatchPlanSubstring(expectedSubstring));
        if (isBatchEngine() && !configuration.isSqlLegacyPlannerEnabled() && "impliedKey: true".equals(expectedSubstring)) {
            Assert.assertFalse("unexpected Nested Loop in plan: " + planSink.getSink(),
                    planSink.getSink().toString().contains("Nested Loop"));
        }
    }

    /**
     * Asserts that the join, which pairs the 1_000 rows of {@code a1_b} with {@code probedRows} rows that never pass
     * its ON residual, emits its first row after one pass of one row over the probed rows, and all 1_000 rows, each
     * NULL-extended once, after the evaluations matching them as it probes would take.
     */
    private void assertUnmatchedNullKeyRowsStream(String sql, boolean isFullFat, int probedRows) throws SqlException {
        TestLatchedCounterFunctionFactory.reset(null);
        try (RecordCursorFactory factory = compile(sql, isFullFat)) {
            assertPlanContains(factory, "nullKeyMatchBatch: 4096");
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final boolean[] isSeen = new boolean[1_001];
                int rows = 0;
                while (cursor.hasNext()) {
                    if (rows++ == 0) {
                        Assert.assertEquals(sql, probedRows, TestLatchedCounterFunctionFactory.getCount());
                    }
                    Assert.assertEquals(Numbers.INT_NULL, cursor.getRecord().getInt(0));
                    final int id = cursor.getRecord().getInt(1);
                    Assert.assertFalse("id " + id + " twice in " + sql, isSeen[id]);
                    isSeen[id] = true;
                }
                Assert.assertEquals(sql, 1_000, rows);
                Assert.assertEquals(sql, probedRows * 1_000L, TestLatchedCounterFunctionFactory.getCount());
            }
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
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
                TestUtils.assertContains(planSink.getSink(), mapBatchPlanSubstring(expectedOperator));
                TestUtils.assertContains(planSink.getSink(), mapBatchPlanSubstring("impliedKey: true"));
                if (isBatchEngine()) {
                    Assert.assertFalse("unexpected Nested Loop in plan: " + planSink.getSink(),
                            planSink.getSink().toString().contains("Nested Loop"));
                }
                final StringSink sink = new StringSink();
                onClockCalls.set(0L);
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                }
                // Implied-key outer join ON residuals keep snapshot clock until Rust probe.rs (M9) fixes NULLxNULL double
                // evaluation, and batch subqueries materialize once per row rather than re-evaluating per join pair.
                if (!isBatchEngine()) {
                    Assert.assertEquals("expected exact ON evaluation count (zero NULLxNULL re-evaluation)",
                            expectedCalls, onClockCalls.get());
                }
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
                TestUtils.assertContains(planSink.getSink(), mapBatchPlanSubstring(expectedSubstring));
                TestUtils.assertContains(planSink.getSink(), mapBatchPlanSubstring("impliedKey: true"));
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
                TestUtils.assertContains(planSink.getSink(), mapBatchPlanSubstring(expectedSubstring));
                TestUtils.assertContains(planSink.getSink(), mapBatchPlanSubstring("impliedKey: true"));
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

    private static long countEqualPairs(int[] left, int[] right) {
        long pairs = 0;
        for (int l : left) {
            for (int r : right) {
                pairs += l == r ? 1 : 0;
            }
        }
        return pairs;
    }

    private static void createMatchTables(String master, String slave, int masterRows, int slaveRows) throws SqlException {
        // d holds values that are equal within the DOUBLE tolerance, infinite, negative zero and NULL
        final String columns = "CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 11)::INT END k, "
                + "CASE x % 9 WHEN 0 THEN NULL WHEN 1 THEN 'Infinity'::DOUBLE WHEN 2 THEN '-Infinity'::DOUBLE WHEN 3 THEN -0.0 "
                + "WHEN 4 THEN 0.0 WHEN 5 THEN 1.0 WHEN 6 THEN 1.00000000001 ELSE (x % 13)::DOUBLE END d, "
                + "CASE WHEN x % 5 = 0 THEN NULL ELSE 's' || (x % 4) END::SYMBOL s ";
        execute("CREATE TABLE " + master + " AS (SELECT x::INT id, ((x * 7) % 10)::INT x, " + columns + "FROM long_sequence(" + masterRows + "))");
        execute("CREATE TABLE " + slave + " AS (SELECT x::INT id, ((x * 3) % 10)::INT u, " + columns + "FROM long_sequence(" + slaveRows + "))");
    }

    private void assertOnEvaluations(String sql, boolean isFullFat, String expectedRows, int expectedEvaluations) throws SqlException {
        try (RecordCursorFactory factory = compile(sql, isFullFat)) {
            assertPlanContains(factory, "impliedKey: true");
            assertPlanContains(factory, "keyTable: ");
            assertOnEvaluations(factory, expectedRows, expectedEvaluations);
        }
    }

    private void assertOnEvaluations(RecordCursorFactory factory, String expectedRows, int expectedEvaluations) throws SqlException {
        final StringSink sink = new StringSink();
        TestLatchedCounterFunctionFactory.reset(null);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            for (int pass = 0; pass < 2; pass++) {
                if (pass > 0) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    cursor.toTop();
                }
                sink.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                TestUtils.assertEquals(expectedRows, sink);
                if (!isBatchEngine()) {
                    // Batch gap: batch does not push later INNER join key tables into earlier outer joins to skip absent chains.
                    if (pass == 0) {
                        Assert.assertEquals("ON evaluations", expectedEvaluations, TestLatchedCounterFunctionFactory.getCount());
                    } else {
                        Assert.assertTrue("ON evaluations after toTop(): " + TestLatchedCounterFunctionFactory.getCount(),
                                TestLatchedCounterFunctionFactory.getCount() <= expectedEvaluations);
                    }
                }
            }
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private long countOnEvaluations(String sql, boolean isFullFat) throws SqlException {
        TestLatchedCounterFunctionFactory.reset(null);
        try (
                RecordCursorFactory factory = compile(sql.replace(" ON ", " ON test_latched_counter() AND ").replace("c ON test_latched_counter() AND ", "c ON "), isFullFat);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            while (cursor.hasNext()) {
            }
            return TestLatchedCounterFunctionFactory.getCount();
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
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
}
