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

import io.questdb.PropertyKey;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class OrderByRewriteProjectionTest extends AbstractCairoTest {

    private static final String BASE_DDL = """
            CREATE TABLE t (
                sym SYMBOL INDEX,
                k INT,
                lk LONG,
                vk VARCHAR,
                c0 SYMBOL,
                c1 LONG,
                c2 DOUBLE,
                arr DOUBLE[],
                ts TIMESTAMP
            ) TIMESTAMP(ts) PARTITION BY DAY""";

    private static final String BASE_INSERT = """
            INSERT INTO t VALUES
                ('a0', 65, 30, 'v1', 'b0', 10, 1.5, ARRAY[1.0, 2.0], '2024-01-01T00:00:00.000000Z'),
                ('a1', 66, 10, 'v2', 'b1', -5, NULL, ARRAY[3.0, 4.0], '2024-01-01T01:00:00.000000Z'),
                (NULL, NULL, 20, '', 'b0', 0, 2.5, ARRAY[5.0, 6.0], '2024-01-01T02:00:00.000000Z')""";

    @Test
    public void testFuzzerQueryRejectsInvalidCastInsteadOfCrashing() throws Exception {
        for (boolean isExprAliasEnabled : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, String.valueOf(isExprAliasEnabled));
                execute(BASE_DDL);
                execute(BASE_INSERT);
                assertException(
                        "SELECT cast(k AS CHAR), 'R', (((CASE WHEN c2 IS NULL THEN NULL END) + c1))::IPv4, vk, 'K'"
                                + " FROM (SELECT * FROM t) ORDER BY ts ASC LIMIT 5",
                        74,
                        "there is no matching function `cast` with the argument types: (LONG, IPv4)"
                );
                execute("DROP TABLE t");
            });
        }
    }

    @Test
    public void testOrderByWithArrayAndBetweenProjections() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_DDL);
            execute(BASE_INSERT);

            // SET_OPERATION (BETWEEN) without and with colliding alias
            assertQuery("SELECT cast(k AS CHAR) AS ch, c1 BETWEEN 0 AND 10 AS in_range FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tin_range
                            \ttrue
                            B\tfalse
                            A\ttrue
                            """);

            assertQuery("SELECT cast(k AS CHAR) AS ch, c1 BETWEEN 0 AND 10 AS k FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tk
                            \ttrue
                            B\tfalse
                            A\ttrue
                            """);

            // ARRAY_ACCESS without and with colliding alias
            assertQuery("SELECT cast(k AS CHAR) AS ch, arr[1] AS first_el FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tfirst_el
                            \t5.0
                            B\t3.0
                            A\t1.0
                            """);

            assertQuery("SELECT cast(k AS CHAR) AS ch, arr[1] AS k FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tk
                            \t5.0
                            B\t3.0
                            A\t1.0
                            """);

            // ARRAY_CONSTRUCTOR without and with colliding alias
            assertQuery("SELECT cast(k AS CHAR) AS ch, ARRAY[c2] AS a FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\ta
                            \t[2.5]
                            B\t[null]
                            A\t[1.5]
                            """);

            assertQuery("SELECT cast(k AS CHAR) AS ch, ARRAY[c2] AS k FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tk
                            \t[2.5]
                            B\t[null]
                            A\t[1.5]
                            """);

            // Same-projection references to BETWEEN, ARRAY_CONSTRUCTOR, and ARRAY_ACCESS
            assertQuery("SELECT c1 BETWEEN 0 AND 10 AS x, x AS x2 FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tx2
                            true\ttrue
                            false\tfalse
                            true\ttrue
                            """);

            assertQuery("SELECT ARRAY[c2] AS x, x AS x2 FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tx2
                            [2.5]\t[2.5]
                            [null]\t[null]
                            [1.5]\t[1.5]
                            """);

            assertQuery("SELECT arr[1] AS x, x AS x2 FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tx2
                            5.0\t5.0
                            3.0\t3.0
                            1.0\t1.0
                            """);
        });
    }

    @Test
    public void testOrderByWithBindVariableCollidingAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_DDL);
            execute(BASE_INSERT);

            final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), bvs, null);

                bvs.setStr(0, "bound1");
                assertQuery("SELECT cast(k AS CHAR) AS ch, $1 AS k FROM t ORDER BY ts DESC")
                        .noLeakCheck()
                        .withContext(ctx)
                        .expectSize()
                        .returns("""
                                ch\tk
                                \tbound1
                                B\tbound1
                                A\tbound1
                                """);

                // Qualified ORDER BY colliding with bind-variable projection alias
                assertQuery("SELECT cast(k AS CHAR) AS ch, $1 AS lk FROM t ORDER BY t.lk ASC")
                        .noLeakCheck()
                        .withContext(ctx)
                        .expectSize()
                        .returns("""
                                ch\tlk
                                B\tbound1
                                \tbound1
                                A\tbound1
                                """);

                bvs.setStr(0, "bound2");
                assertQuery("SELECT cast(k AS CHAR) AS ch, $1 AS k FROM t ORDER BY ts ASC")
                        .noLeakCheck()
                        .withContext(ctx)
                        .expectSize()
                        .returns("""
                                ch\tk
                                A\tbound2
                                B\tbound2
                                \tbound2
                                """);
            }
        });
    }

    @Test
    public void testOrderByWithCaseDifferingLiteralNormalization() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_DDL);
            execute(BASE_INSERT);

            // Uppercase TS emitted into synthetic first; lowercase ts literal normalized to match synthetic alias.
            assertQuery("SELECT cast(TS AS LONG) AS ts_num, ts FROM t ORDER BY lk ASC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts_num\tts
                            1704070800000000\t2024-01-01T01:00:00.000000Z
                            1704074400000000\t2024-01-01T02:00:00.000000Z
                            1704067200000000\t2024-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByWithCollidingConstantInSubqueryCteUnionAndWalParquet() throws Exception {
        for (boolean isExprAliasEnabled : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, String.valueOf(isExprAliasEnabled));
                execute(BASE_DDL + " WAL");
                execute(BASE_INSERT);
                drainWalQueue();
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                drainWalQueue();

                // Direct table, unaliased constant 'K' colliding with column k under legacy alias rules
                final String expectedUnaliased = isExprAliasEnabled
                        ? """
                        k::CHAR\t'K'
                        A\tK
                        B\tK
                        \tK
                        """
                        : """
                        cast\tK
                        A\tK
                        B\tK
                        \tK
                        """;
                assertQuery("SELECT cast(k AS CHAR), 'K' FROM t ORDER BY ts ASC")
                        .noLeakCheck()
                        .expectSize()
                        .returns(expectedUnaliased);

                // Subquery + WHERE + LIMIT
                assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS k FROM (SELECT * FROM t) WHERE lk >= 20 ORDER BY ts DESC LIMIT 2")
                        .noLeakCheck()
                        .returns("""
                                ch\tk
                                \tfoo
                                A\tfoo
                                """);

                // Negative LIMIT
                assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS k FROM t ORDER BY ts ASC LIMIT -2")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ch\tk
                                B\tfoo
                                \tfoo
                                """);

                // CTE + reversed constant order ('foo' AS k before cast(k AS CHAR))
                assertQuery("WITH c AS (SELECT * FROM t) SELECT 'foo' AS k, cast(k AS CHAR) AS ch FROM c ORDER BY ts DESC")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tch
                                foo\t
                                foo\tB
                                foo\tA
                                """);

                // UNION ALL
                assertQuery(
                        "(SELECT cast(k AS CHAR) AS ch, 'foo' AS k FROM t WHERE lk = 10 ORDER BY ts ASC)"
                                + " UNION ALL "
                                + "(SELECT cast(k AS CHAR) AS ch, 'bar' AS k FROM t WHERE lk = 30 ORDER BY ts DESC)"
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                ch\tk
                                B\tfoo
                                A\tbar
                                """);
                execute("DROP TABLE t");
                drainWalQueue();
            });
        }
    }

    @Test
    public void testOrderByWithCollidingConstantOnEmptyAndSingleRowTable() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_DDL);

            // Empty table
            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS k FROM t ORDER BY ts ASC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tk
                            """);

            // Single row
            execute("INSERT INTO t VALUES ('a0', 65, 30, 'v1', 'b0', 10, 1.5, ARRAY[1.0], '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS k FROM t ORDER BY ts ASC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tk
                            A\tfoo
                            """);
        });
    }

    @Test
    public void testOrderByWithJoinVirtualProjectionAndCollidingAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, a_only INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE t2 (id INT, b_only INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t1 VALUES
                        (1, 10, '2024-01-01T00:00:00.000000Z'),
                        (2, 20, '2024-01-01T01:00:00.000000Z')""");
            execute("""
                    INSERT INTO t2 VALUES
                        (1, 100, '2024-01-01T00:00:00.000000Z'),
                        (2, 200, '2024-01-01T01:00:00.000000Z')""");

            assertQuery(
                    "SELECT a_only + 1 AS a1, b_only, 'foo' AS a_only"
                            + " FROM t1 a JOIN t2 b ON a.id = b.id ORDER BY a.ts DESC"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            a1\tb_only\ta_only
                            21\t200\tfoo
                            11\t100\tfoo
                            """);
        });
    }

    @Test
    public void testOrderByWithMultiLayerAndWindowBaseParent() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_DDL);
            execute(BASE_INSERT);

            // Multi-layer propagation: windowModel -> innerVirtualModel -> synthetic (covers m != limitModel and m == limitModel)
            assertQuery("SELECT sum(k + 1) OVER () AS s, 'foo' AS ts FROM t ORDER BY t.ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts
                            133.0\tfoo
                            133.0\tfoo
                            133.0\tfoo
                            """);

            assertQuery("SELECT sum(k + 1) OVER () AS s, 'foo' AS lk FROM t ORDER BY t.lk ASC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tlk
                            133.0\tfoo
                            133.0\tfoo
                            133.0\tfoo
                            """);

            // Window model as baseParent (innerVirtualModel cancelled, virtualModel == null in rewriteOrderBy)
            assertQuery("SELECT sum(c1) OVER (PARTITION BY c1) AS s FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s
                            0.0
                            -5.0
                            10.0
                            """);

            assertQuery("SELECT c0, c1, sum(c2) OVER (PARTITION BY c0 ORDER BY c1) AS s FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c0\tc1\ts
                            b0\t0\t2.5
                            b1\t-5\tnull
                            b0\t10\t4.0
                            """);
        });
    }

    @Test
    public void testOrderByQualifiedColumnShadowedByProjectionAlias() throws Exception {
        // #8889: a qualified ORDER BY name reads the table column, a bare one reads the projection alias
        final String[][] cases = {
                {"SELECT b AS k, b FROM t ORDER BY t.k DESC", "k\tb\n5\t5\n20\t20\n10\t10\n"},
                {"SELECT b + 1 AS k, b FROM t ORDER BY t.k DESC", "k\tb\n6\t5\n21\t20\n11\t10\n"},
                {"SELECT abs(b) AS k, b FROM t ORDER BY t.k DESC", "k\tb\n5\t5\n20\t20\n10\t10\n"},
                {"SELECT b AS k, b FROM t x ORDER BY x.k DESC", "k\tb\n5\t5\n20\t20\n10\t10\n"},
                {"SELECT b AS k, b FROM t ORDER BY k DESC", "k\tb\n20\t20\n10\t10\n5\t5\n"},
                {"SELECT k AS b, b AS k FROM t ORDER BY t.b DESC, t.k", "b\tk\n2\t20\n1\t10\n3\t5\n"},
                {"SELECT b AS k FROM t ORDER BY t.k DESC LIMIT 2", "k\n5\n20\n"},
                {"SELECT * FROM (SELECT b AS k, b FROM t ORDER BY t.k DESC)", "k\tb\n5\t5\n20\t20\n10\t10\n"},
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, b INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 5)");
            for (String[] c : cases) {
                assertQuery(c[0]).noLeakCheck().expectSize().returns(c[1]);
            }
            assertQuery("SELECT t.b AS k, u.b FROM t JOIN t u ON t.k = u.k ORDER BY t.k DESC")
                    .noLeakCheck()
                    .returns("""
                            k\tb
                            5\t5
                            20\t20
                            10\t10
                            """);
        });
    }

    @Test
    public void testOrderByWithQualifiedColumnCollidingWithProjectionAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_DDL);
            execute(BASE_INSERT);

            // Constant aliased as ts, ordered by t.ts ASC/DESC: must NOT regress and must elide sort
            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS ts FROM t ORDER BY t.ts ASC")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                VirtualRecord
                                  functions: [k::char,'foo',ts]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ch, ts]
                              1 - columns: [k::CHAR AS ch, 'foo' AS ts, ts AS ts1]
                            """)
                    .returns("""
                            ch\tts
                            A\tfoo
                            B\tfoo
                            \tfoo
                            """);

            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS ts FROM t ORDER BY t.ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                VirtualRecord
                                  functions: [k::char,'foo',ts]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ch, ts]
                              1 - columns: [k::CHAR AS ch, 'foo' AS ts, ts AS ts1]
                              2 - order: ts desc
                            """)
                    .returns("""
                            ch\tts
                            \tfoo
                            B\tfoo
                            A\tfoo
                            """);

            // Computed expression aliased as ts, ordered by t.ts DESC: previously threw Duplicate column [name=ts]
            assertQuery("SELECT cast(k AS CHAR) AS ch, c1 + 1 AS ts FROM t ORDER BY t.ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                VirtualRecord
                                  functions: [k::char,c1+1,ts]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ch, ts]
                              1 - columns: [k::CHAR AS ch, c1 + 1 AS ts, ts AS ts1]
                              2 - order: ts desc
                            """)
                    .returns("""
                            ch\tts
                            \t1
                            B\t-4
                            A\t11
                            """);

            // Constant and expression aliased as lk, ordered by t.lk
            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS lk FROM t ORDER BY t.lk ASC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tlk
                            B\tfoo
                            \tfoo
                            A\tfoo
                            """);

            assertQuery("SELECT cast(k AS CHAR) AS ch, c1 + 1 AS lk FROM t ORDER BY t.lk ASC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tlk
                            B\t-4
                            \t1
                            A\t11
                            """);

            // Constant and expression aliased as k (which is ALSO emitted by cast(k AS CHAR)), ordered by t.k
            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS k FROM t ORDER BY t.k DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tk
                            B\tfoo
                            A\tfoo
                            \tfoo
                            """);

            assertQuery("SELECT cast(k AS CHAR) AS ch, c1 + 1 AS k FROM t ORDER BY t.k DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tk
                            B\t-4
                            A\t11
                            \t1
                            """);

            // Repeated and multi-term qualified ORDER BY colliding with projection aliases
            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS lk FROM t ORDER BY t.lk ASC, t.lk DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tlk
                            B\tfoo
                            \tfoo
                            A\tfoo
                            """);

            assertQuery("SELECT cast(k AS CHAR) AS ch, 'foo' AS lk, 'bar' AS k FROM t ORDER BY t.lk DESC, t.k ASC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ch\tlk\tk
                            A\tfoo\tbar
                            \tfoo\tbar
                            B\tfoo\tbar
                            """);

            // Existing SELECT_MODEL_CHOOSE baseParent (translatingModel kept because lk AS lk_alias renames a column)
            assertQuery("SELECT lk AS lk_alias, c1 + 1 AS k FROM t ORDER BY t.k DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            lk_alias\tk
                            10\t-4
                            30\t11
                            20\t1
                            """);
        });
    }

    @Test
    public void testOrderByWithSameProjectionAliasReferences() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_DDL);
            execute(BASE_INSERT);

            assertQuery("SELECT 'foo' AS x, x AS x2 FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tx2
                            foo\tfoo
                            foo\tfoo
                            foo\tfoo
                            """);

            assertQuery("SELECT c1 + 1 AS x, x AS c1 FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tc1
                            1\t1
                            -4\t-4
                            11\t11
                            """);

            assertQuery("SELECT c1 + 1 AS x, x AS y, y AS z FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tz
                            1\t1\t1
                            -4\t-4\t-4
                            11\t11\t11
                            """);

            assertQuery("SELECT c1 + 1 AS x, x + 10 AS y FROM t ORDER BY ts DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty
                            1\t11
                            -4\t6
                            11\t21
                            """);
        });
    }
}
