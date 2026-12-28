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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Sub-query predicates of WHERE, {@code x IN (SELECT ...)}, {@code x NOT IN (SELECT ...)}, {@code EXISTS (SELECT ...)}
 * and {@code NOT EXISTS (SELECT ...)}, which the batch engine joins as SEMI and ANTI steps. The legacy engine keeps the
 * sub-query functions it had.
 * <p>
 * QuestDB compares NULL equal to NULL, in join keys as in {@code =}, so a NULL value is IN a sub-query that yields a
 * NULL, a correlated equality matches NULL to NULL, and NOT IN is the plain negation of IN. PostgreSQL and DuckDB, the
 * oracle of these expectations, never match NULL, and NOT IN over a sub-query that yields a NULL keeps no row; the
 * tests note each result where the two differ.
 */
public class SubqueryPredicateJoinTest extends AbstractCairoTest {
    // the even ids of kq hold keys of kb, a build of 300_000 sparse LONG keys
    private static final String KEY_SET_BUILD = "CREATE TABLE kb AS (SELECT x * 7_919_000_017 l, (x % 3)::INT m FROM long_sequence(300_000))";
    private static final String KEY_SET_PROBE = """
            CREATE TABLE kq AS (SELECT x id, CASE WHEN x % 2 = 0 THEN x * 7_919_000_017 ELSE -x END l, (x % 2)::INT m FROM long_sequence(10))""";
    // the probe rows 2, 4, 6, 8 and 10 find their key, whose single build row x has m = x % 3: 2, 1, 0, 2 and 1, which
    // the residuals of a summary and of rows keep but for row 6; a query limit of 2 MiB fails each build
    private static final String[][] KEY_SET_QUERIES = {
            {"SELECT count() n, sum(id) s FROM kq WHERE EXISTS (SELECT * FROM kb WHERE kb.l = kq.l)", """
                    n\ts
                    5\t30
                    """},
            {"SELECT count() n, sum(id) s FROM kq WHERE EXISTS (SELECT * FROM kb WHERE kb.l = kq.l AND kb.m <> kq.m)", """
                    n\ts
                    4\t24
                    """},
            {"SELECT count() n, sum(id) s FROM kq WHERE EXISTS (SELECT * FROM kb WHERE kb.l = kq.l AND kb.m * 2 > kq.m + 1)", """
                    n\ts
                    4\t24
                    """},
    };
    private static final String T = """
            CREATE TABLE t (id INT, a INT, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY""";
    private static final String T_ROWS = """
            INSERT INTO t VALUES
                (1, 1, 'x', 'p', '2024-01-01'),
                (2, 2, 'y', 'q', '2024-01-02'),
                (3, 3, 'z', NULL, '2024-01-03'),
                (4, NULL, NULL, 'r', '2024-01-04'),
                (5, 1, 'x', 'p', '2024-01-05')""";
    private static final String U = "CREATE TABLE u (a INT, s SYMBOL, v VARCHAR, b INT)";
    private static final String U_ROWS = """
            INSERT INTO u VALUES
                (1, 'x', 'p', 10),
                (1, 'x', 'p', 11),
                (3, 'w', 'r', 99),
                (NULL, NULL, NULL, 0)""";

    @Override
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
    }

    @Override
    public void tearDown() throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        super.tearDown();
    }

    @Test
    public void testAfterJoin() throws Exception {
        // the probe reads the rows of a join; an empty sub-query keeps every row from NOT IN and none from IN
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE w (id INT, c VARCHAR)");
            execute("INSERT INTO w VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five')");
            assertRows("SELECT t.id, w.c FROM t JOIN w ON t.id = w.id WHERE t.a NOT IN (SELECT a FROM u WHERE b > 100) ORDER BY t.id", """
                    id\tc
                    1\tone
                    2\ttwo
                    3\tthree
                    4\tfour
                    5\tfive
                    """);
            assertRows("SELECT t.id, w.c FROM t JOIN w ON t.id = w.id WHERE t.a IN (SELECT a FROM u WHERE b > 100) ORDER BY t.id", """
                    id\tc
                    """);
            assertRows("SELECT t.id, w.c FROM t JOIN w ON t.id = w.id WHERE t.a NOT IN (SELECT a FROM u) ORDER BY t.id", """
                    id\tc
                    2\ttwo
                    """);
        });
    }

    @Test
    public void testAfterOuterJoin() throws Exception {
        // WHERE filters the rows a RIGHT or FULL join emits, those it NULL-extends too, whether the join has a key or the
        // query reads the block. p.x > q.y pairs q's 1 with p's 2, 3 and NULL, q's 5 with p's 3 and NULL, and q's 3 and
        // p's 1 with no row
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p AS (SELECT CASE WHEN x = 4 THEN NULL ELSE x::INT END k, (x * 10)::INT x FROM long_sequence(4))");
            execute("CREATE TABLE q (k INT, y INT)");
            execute("INSERT INTO q VALUES (1, 15), (3, 100), (5, 25)");
            execute("CREATE TABLE c AS (SELECT (x * 2 - 1)::INT k FROM long_sequence(2))");
            execute("CREATE TABLE s AS (SELECT (x * 2 - 1)::INT k FROM long_sequence(3))");
            final String right = "SELECT p.k, q.k FROM p RIGHT JOIN q ON p.x > q.y WHERE ";
            final String full = "SELECT p.k, q.k FROM p FULL JOIN q ON p.x > q.y WHERE ";
            final String none = "k\tk1\n";
            final String matched = none + "3\t1\n3\t5\n";
            final String joined = none + "null\t1\nnull\t3\nnull\t5\n2\t1\n3\t1\n3\t5\n";
            final String[][] cases = {
                    {right + "p.k IN (SELECT k FROM s)", matched},
                    {right + "p.k NOT IN (SELECT k FROM s)", none + "null\t1\nnull\t3\nnull\t5\n2\t1\n"},
                    {right + "p.k + 0 IN (SELECT k FROM s)", matched},
                    {right + "EXISTS (SELECT 1 FROM s WHERE s.k = p.k)", matched},
                    {right + "EXISTS (SELECT 1 FROM s WHERE k > 100)", none},
                    {right + "NOT EXISTS (SELECT 1 FROM s WHERE k > 100)", joined},
                    {right + "p.k IN (SELECT k FROM s) AND q.k IN (SELECT k FROM c)", none + "3\t1\n"},
                    {full + "p.k IN (SELECT k FROM s)", none + "1\tnull\n3\t1\n3\t5\n"},
                    {full + "q.k IN (SELECT k FROM s)", joined},
                    {full + "q.k NOT IN (SELECT k FROM s)", none + "1\tnull\n"},
                    {full + "EXISTS (SELECT 1 FROM s WHERE k > 100)", none},
                    {"SELECT p.k, q.k FROM p CROSS JOIN c RIGHT JOIN q ON c.k = q.k WHERE p.k IN (SELECT k FROM s)", none + "1\t1\n1\t3\n3\t1\n3\t3\n"},
                    {"SELECT p.k, q.k FROM p RIGHT JOIN q ON p.k = q.k WHERE p.k IN (SELECT k FROM s)", none + "1\t1\n3\t3\n"},
                    {"SELECT p.k, q.k FROM p FULL JOIN q ON p.k = q.k WHERE p.k NOT IN (SELECT k FROM s)", none + "null\tnull\nnull\t5\n2\tnull\n"},
            };
            for (String[] query : cases) {
                assertRows(query[0] + " ORDER BY 1, 2", query[1]);
            }
        });
    }

    @Test
    public void testBindVariable() throws Exception {
        // a new value of the bind variable of the sub-query changes the rows of a compiled query
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT id FROM t WHERE a IN (SELECT a FROM u WHERE b > $1) ORDER BY id";
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            assertRows(sql, """
                    id
                    1
                    3
                    5
                    """);
            bindVariableService.setInt(0, 50);
            assertRows(sql, """
                    id
                    3
                    """);
        });
    }

    @Test
    public void testContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // in a sub-query of FROM and in a CTE
            assertRows("SELECT id FROM (SELECT id FROM t WHERE a IN (SELECT a FROM u)) WHERE id > 1 ORDER BY id", """
                    id
                    3
                    4
                    5
                    """);
            assertRows("WITH q AS (SELECT a FROM u WHERE b < 50) SELECT id FROM t WHERE a IN (SELECT a FROM q) ORDER BY id", """
                    id
                    1
                    4
                    5
                    """);
            // under GROUP BY, ORDER BY with LIMIT, and beside other conjuncts of WHERE
            assertRows("SELECT s, count() n FROM t WHERE a IN (SELECT a FROM u) GROUP BY s ORDER BY s", """
                    s\tn
                    \t1
                    x\t2
                    z\t1
                    """);
            assertRows("SELECT id FROM t WHERE a IN (SELECT a FROM u) ORDER BY id DESC LIMIT 2", """
                    id
                    5
                    4
                    """);
            assertRows("SELECT id FROM t WHERE id > 1 AND a IN (SELECT a FROM u) AND v IS NOT NULL ORDER BY id", """
                    id
                    4
                    5
                    """);
            // the designated timestamp of the probing input survives the join
            assertQuery("SELECT id, ts FROM t WHERE a NOT IN (SELECT a FROM u)")
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            id\tts
                            2\t2024-01-02T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCorrelatedIn() throws Exception {
        // DuckDB agrees: the NULL key of row 4 matches the NULL row of u, whose b fails the condition
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a IN (SELECT a FROM u WHERE u.b > t.id) ORDER BY id", """
                    id
                    1
                    3
                    5
                    """);
        });
    }

    @Test
    public void testCorrelatedKeylessAggregate() throws Exception {
        // an aggregate without GROUP BY yields a row for each outer row, which the join of its keys cannot tell
        assertMemoryLeak(() -> {
            createTables();
            assertException("SELECT id FROM t WHERE EXISTS (SELECT count() FROM u WHERE u.a = t.a)", 23,
                    "sub-query predicate over a correlated aggregate without GROUP BY is not supported");
        });
    }

    @Test
    public void testEmptySubquery() throws Exception {
        // DuckDB agrees: a sub-query without rows holds no value, so IN keeps no row and NOT IN keeps every row
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a IN (SELECT a FROM u WHERE b > 100) ORDER BY id", """
                    id
                    """);
            assertRows("SELECT id FROM t WHERE a NOT IN (SELECT a FROM u WHERE b > 100) ORDER BY id", """
                    id
                    1
                    2
                    3
                    4
                    5
                    """);
            assertRows("SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.a = t.a AND b > 100) ORDER BY id", """
                    id
                    1
                    2
                    3
                    4
                    5
                    """);
        });
    }

    @Test
    public void testExists() throws Exception {
        // DuckDB keeps 1, 3, 5: it matches no NULL key
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE EXISTS (SELECT * FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    1
                    3
                    4
                    5
                    """);
        });
    }

    @Test
    public void testExistsWithResidual() throws Exception {
        // DuckDB agrees: the ON residual decides, per probe row, whether any row of its key passes
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE EXISTS (SELECT * FROM u WHERE u.a = t.a AND u.b > t.id * 10) ORDER BY id", """
                    id
                    1
                    3
                    """);
            assertRows("SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.a = t.a AND u.b > t.id * 10) ORDER BY id", """
                    id
                    2
                    4
                    5
                    """);
        });
    }

    @Test
    public void testExplain() throws Exception {
        // the steps take the names of unnamed sub-queries, after the query block itself, _xQdbA0
        assertMemoryLeak(() -> {
            createTables();
            assertPlan("SELECT id FROM t WHERE a IN (SELECT a FROM u)", """
                    QUERY PLAN
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Hash Semi Join |       |       1 |
                    |  2 |   ├─Table Scan   | t     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | u     |       1 |
                    -------------------------------------------

                      0 - columns: [t.id]
                      1 - condition: t.a = _xQdbA1.a

                    Note
                      - operation 3 keeps the keys of its rows
                    """);
            assertPlan("SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.a = t.a AND u.b > t.id)", """
                    QUERY PLAN
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Anti Join   |       |       1 |
                    |  2 |   ├─Table Scan     | t     |       1 |
                    |  3 |   └─Hash Build     |       |       1 |
                    |  4 |     └─Projection   |       |       1 |
                    |  5 |       └─Table Scan | u     |       1 |
                    ---------------------------------------------

                      0 - columns: [t.id]
                      1 - condition: t.a = _xQdbA1.__qdb_outer_ref__0_a
                          filter: _xQdbA1.b > t.id
                      4 - columns: [b, a AS __qdb_outer_ref__0_a]

                    Note
                      - operation 1 decides the filter from the maximum of _xQdbA1.b per key
                      - operation 3 keeps a summary of its rows per key
                    """);
            // a residual other than one comparison of two columns of one type evaluates over the candidate pairs
            assertPlan("SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.a = t.a AND u.b + 1 > t.id)", """
                    QUERY PLAN
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Anti Join   |       |       1 |
                    |  2 |   ├─Table Scan     | t     |       1 |
                    |  3 |   └─Hash Build     |       |       1 |
                    |  4 |     └─Projection   |       |       1 |
                    |  5 |       └─Table Scan | u     |       1 |
                    ---------------------------------------------

                      0 - columns: [t.id]
                      1 - condition: t.a = _xQdbA1.__qdb_outer_ref__0_a
                          filter: _xQdbA1.b + 1 > t.id
                      4 - columns: [b, a AS __qdb_outer_ref__0_a]
                    """);
            assertPlan("SELECT id FROM t WHERE EXISTS (SELECT a FROM u WHERE b > 50)", """
                    QUERY PLAN
                    --------------------------------------------------
                    | Id | Operation               | Table | Workers |
                    --------------------------------------------------
                    |  0 | Projection              |       |       1 |
                    |  1 | └─Nested Loop Semi Join |       |       1 |
                    |  2 |   ├─Table Scan          | t     |       1 |
                    |  3 |   └─Build               |       |       1 |
                    |  4 |     └─Projection        |       |       1 |
                    |* 5 |       └─Table Scan      | u     |       1 |
                    --------------------------------------------------

                      0 - columns: [t.id]
                      4 - columns: []
                      5 - filter: b > 50
                    """);
        });
    }

    @Test
    public void testIn() throws Exception {
        // DuckDB keeps 1, 3, 5: NULL is IN no set there
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a IN (SELECT a FROM u) ORDER BY id", """
                    id
                    1
                    3
                    4
                    5
                    """);
        });
    }

    @Test
    public void testInOfNulls() throws Exception {
        // a sub-query that selects NULL has a value for NULL to equal only where it returns a row
        assertMemoryLeak(() -> {
            createTables();
            for (String column : new String[]{"s", "v", "a"}) {
                assertRows("SELECT id FROM t WHERE " + column + " IN (SELECT NULL FROM u WHERE b > 100) ORDER BY id", "id\n");
                assertRows("SELECT id FROM t WHERE " + column + " IN (SELECT NULL FROM u) ORDER BY id", column.equals("v") ? "id\n3\n" : "id\n4\n");
            }
        });
    }

    @Test
    public void testInReadsTheFirstColumn() throws Exception {
        // the other columns of the sub-query decide nothing, as in LEGACY's IN of a SYMBOL
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a IN (SELECT a, b FROM u) ORDER BY id", """
                    id
                    1
                    3
                    4
                    5
                    """);
            assertRows("SELECT id FROM t WHERE a IN (SELECT b, a FROM u) ORDER BY id", "id\n");
            assertRows("SELECT id FROM t WHERE a NOT IN (SELECT a, b FROM u) ORDER BY id", "id\n2\n");
            assertRows("SELECT id FROM t WHERE a * 3 IN (SELECT a, b FROM u) ORDER BY id", "id\n1\n4\n5\n");
            assertRows("SELECT id FROM t WHERE s IN (SELECT s, a, s FROM u) ORDER BY id", "id\n1\n4\n5\n");
            assertRows("SELECT id FROM t WHERE a IN (SELECT u.a, u.b FROM u WHERE u.s = t.s) ORDER BY id", "id\n1\n4\n5\n");
            execute("CREATE TABLE no_columns (x INT)");
            execute("ALTER TABLE no_columns DROP COLUMN x");
            assertException("SELECT id FROM t WHERE a IN (SELECT * FROM no_columns)", 29, "select must provide exactly one column");
        });
    }

    @Test
    public void testKeyTypes() throws Exception {
        // the keys 1..10 of kt against the even keys 2..10 of ku, of each type: each key is a value of 1..10
        final String[] keys = {
                "%s::BYTE", "%s::SHORT", "(%s + 64)::SHORT::CHAR", "%s::INT", "%s::LONG", "%s::FLOAT", "%s::DOUBLE", "%s::DATE",
                "%s::TIMESTAMP", "%s::TIMESTAMP_NS", "%s::VARCHAR", "%s::STRING", "%s::SYMBOL", "%s::INT::IPv4", "to_uuid(%s, 0)",
                "to_long256(%s, 0, 0, 0)", "%s::DECIMAL(4, 1)", "%s::DECIMAL(18, 2)", "%s::DECIMAL(38, 3)", "%s::DECIMAL(60, 4)"
        };
        assertMemoryLeak(() -> {
            for (String key : keys) {
                execute("CREATE TABLE kt AS (SELECT x id, " + String.format(key, "x") + " k FROM long_sequence(10))");
                execute("CREATE TABLE ku AS (SELECT " + String.format(key, "(x * 2)") + " k FROM long_sequence(5))");
                final String type = key;
                final StringSink in = new StringSink();
                printSql("SELECT count() n, sum(id) s FROM kt WHERE k IN (SELECT k FROM ku)", in);
                TestUtils.assertEquals(type, "n\ts\n5\t30\n", in);
                final StringSink notIn = new StringSink();
                printSql("SELECT count() n, sum(id) s FROM kt WHERE k NOT IN (SELECT k FROM ku)", notIn);
                TestUtils.assertEquals(type, "n\ts\n5\t25\n", notIn);
                execute("DROP TABLE kt");
                execute("DROP TABLE ku");
            }
        });
    }

    @Test
    public void testMixedWidthKeys() throws Exception {
        // an INT correlation against a LONG column compares the values: the keys 1..10 of kt against the even keys 2..10
        // of ku, NULL against NULL, and a LONG beyond the range of INT that matches nothing; IN compares the same values,
        // though the two columns cannot key its step
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kt AS (SELECT x id, CASE WHEN x = 11 THEN NULL ELSE x::INT END i, CASE WHEN x = 11 THEN NULL ELSE x END l FROM long_sequence(11))");
            execute("""
                    CREATE TABLE ku AS (
                        SELECT CASE WHEN x = 6 THEN NULL WHEN x = 7 THEN 4_294_967_298 ELSE x * 2 END l,
                            CASE WHEN x = 6 THEN NULL ELSE (x * 2)::INT END i
                        FROM long_sequence(7)
                    )""");
            // 2, 4, 6, 8, 10 and 11, whose NULL matches ku's
            assertQuery("SELECT count() n, sum(id) s FROM kt WHERE EXISTS (SELECT * FROM ku WHERE ku.l = kt.i)").noRandomAccess().expectSize().returns("""
                    n\ts
                    6\t41
                    """);
            assertQuery("SELECT count() n, sum(id) s FROM kt WHERE EXISTS (SELECT * FROM ku WHERE ku.i = kt.l)").noRandomAccess().expectSize().returns("""
                    n\ts
                    6\t41
                    """);
            assertQuery("SELECT count() n, sum(id) s FROM kt WHERE NOT EXISTS (SELECT * FROM ku WHERE ku.l = kt.i)").noRandomAccess().expectSize().returns("""
                    n\ts
                    5\t25
                    """);
            assertQuery("SELECT count() n, sum(id) s FROM kt WHERE i IN (SELECT l FROM ku)").noRandomAccess().expectSize().returns("""
                    n\ts
                    6\t41
                    """);
            assertQuery("SELECT count() n, sum(id) s FROM kt WHERE l NOT IN (SELECT i FROM ku)").noRandomAccess().expectSize().returns("""
                    n\ts
                    5\t25
                    """);
            assertException("SELECT count() n FROM kt WHERE (id > 5) IN (SELECT l FROM ku)", 40, "there is no matching operator `=` with the argument types: BOOLEAN = LONG");
        });
    }

    @Test
    public void testInValueReadsAJoin() throws Exception {
        // the value looked up can be a sub-query with a join of its own, before or after another predicate whose value is
        // computed: the largest a of u below 90 is 1, which s holds, and the ids 2 and 4 are one less than a k of s
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE s AS (SELECT (x * 2 - 1)::INT k FROM long_sequence(3))");
            final String computed = "id + 1 IN (SELECT k FROM s)";
            final String joined = "(SELECT max(u.a) FROM u JOIN s ON u.a = s.k WHERE u.b < 90) IN (SELECT k FROM s)";
            final String expected = "id\n2\n4\n";
            assertRows("SELECT id FROM t WHERE " + computed + " ORDER BY id", expected);
            assertRows("SELECT id FROM t WHERE " + joined + " ORDER BY id", "id\n1\n2\n3\n4\n5\n");
            assertRows("SELECT id FROM t WHERE " + computed + " AND " + joined + " ORDER BY id", expected);
            assertRows("SELECT id FROM t WHERE " + joined + " AND " + computed + " ORDER BY id", expected);
            assertRows("SELECT id FROM t WHERE " + computed + " AND " + joined.replace(" IN ", " NOT IN ") + " ORDER BY id", "id\n");
            // a value that changes with every evaluation has none to look up
            assertException("SELECT id FROM t WHERE rnd_int(1, 2, 0) NOT IN (SELECT k FROM s)", 23, "non-deterministic value is not supported in IN (query)");
        });
    }

    @Test
    public void testKeySetCancellation() throws Exception {
        // a cancellation at the first check, halfway through and at the last check fails the query, which frees the key
        // set and its lanes, of keys, of their summaries and of rows, and then returns its rows again
        assertMemoryLeak(() -> {
            execute(KEY_SET_BUILD);
            execute(KEY_SET_PROBE);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final long[] checks = {0};
            final long[] cancelAt = {-1};
            for (String[] query : KEY_SET_QUERIES) {
                try (RecordCursorFactory factory = select(query[0])) {
                    checks[0] = 0;
                    cancelAt[0] = -1;
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(cancellingBreaker(checks, cancelAt));
                    assertKeySetRows(factory, query[1]);
                    final long total = checks[0];
                    Assert.assertTrue(total > 2);
                    for (long at : new long[]{1, total / 2, total}) {
                        checks[0] = 0;
                        cancelAt[0] = at;
                        final CairoException e = Assert.assertThrows(CairoException.class, () -> assertKeySetRows(factory, query[1]));
                        Assert.assertTrue(e.isInterruption());
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(cancellingBreaker(checks, cancelAt));
                    }
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    assertKeySetRows(factory, query[1]);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                }
            }
        });
    }

    @Test
    public void testKeySetBuildsOverlapWithinTheMemoryLimit() throws Exception {
        // the key set of a SEMI step builds beside the build of an inner join only while the query limit leaves room for
        // the estimated size of both: key sets of keys, of rows and of summaries, of fixed keys and of a VARCHAR key,
        // whose size no build estimates. From a limit with room for both down to one they do not fit in, each execution
        // returns the rows of the oracle or fails for memory, and leaks nothing
        final TestWorkerPool pool = new TestWorkerPool("key-set-limits", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE kp AS (SELECT x id, (x % 3_001)::INT k, (x % 13)::INT c, (x % 503)::VARCHAR v,
                        timestamp_sequence('2024-01-01', 60_000_000) ts
                    FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE kb AS (SELECT (x * 3 % 4_000)::INT k, (x % 7)::INT c, (x * 2 % 900)::VARCHAR v
                    FROM long_sequence(60_000))""", context);
            engine.execute("CREATE TABLE kc AS (SELECT (x % 13)::INT c, x w FROM long_sequence(26))", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            final String[] conditions = {"kb.k = kp.k", "kb.k = kp.k AND kb.c < kp.c", "kb.k = kp.k AND kb.c * 2 > kp.c + 1", "kb.v = kp.v"};
            try {
                for (String condition : conditions) {
                    final String matched = "SELECT DISTINCT kp.id mid FROM kp JOIN kb ON " + condition;
                    TestUtils.printSql(compiler, context, "SELECT count() n, sum(kp.id) s, sum(kc.w) w FROM kp JOIN kc ON kc.c = kp.c JOIN ("
                            + matched + ") m ON kp.id = m.mid", expected);
                    final String sql = "SELECT count() n, sum(kp.id) s, sum(kc.w) w FROM kp JOIN kc ON kc.c = kp.c WHERE EXISTS (SELECT * FROM kb WHERE "
                            + condition + ")";
                    int succeeded = 0;
                    for (long limit : new long[]{256L << 20, 32L << 20, 8L << 20, 4L << 20, 2L << 20, 1L << 20, 512L << 10}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try {
                            TestUtils.printSql(compiler, context, sql, actual);
                            TestUtils.assertEquals(condition, expected, actual);
                            succeeded++;
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                        }
                    }
                    Assert.assertTrue(condition, succeeded > 0);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testKeySetMemoryLimit() throws Exception {
        // the key set outgrows a query limit of 2 MiB: the query fails, frees what it held, and returns its rows once
        // the limit allows it
        assertMemoryLeak(() -> {
            execute(KEY_SET_BUILD);
            execute(KEY_SET_PROBE);
            for (String[] query : KEY_SET_QUERIES) {
                try (RecordCursorFactory factory = select(query[0])) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
                    try {
                        final CairoException e = Assert.assertThrows(CairoException.class, () -> assertKeySetRows(factory, query[1]));
                        TestUtils.assertContains(e.getFlyweightMessage(), "native join: query memory limit exceeded");
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    assertKeySetRows(factory, query[1]);
                }
            }
        });
    }

    @Test
    public void testLatestOnKeepsSubqueryFunction() throws Exception {
        // LATEST ON filters by WHERE before it picks its rows, so the batch engine keeps the sub-query function there
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE s IN (SELECT s FROM u WHERE b < 50) LATEST ON ts PARTITION BY s", """
                    id
                    4
                    5
                    """);
        });
    }

    @Test
    public void testLegacyEngineKeepsSubqueryFunctions() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertException("SELECT id FROM t WHERE EXISTS (SELECT * FROM u WHERE u.a = t.a)", 59, "Invalid table name or alias");
            assertQuery("SELECT id FROM t WHERE s IN (SELECT s FROM u)")
                    .returns("""
                            id
                            1
                            4
                            5
                            """);
        });
    }

    @Test
    public void testNestedSubqueryPredicates() throws Exception {
        // DuckDB keeps 1, 5: the inner IN keeps the NULL row of u, whose NULL key matches row 4 here
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a IN (SELECT a FROM u WHERE b IN (SELECT b FROM u WHERE b < 50)) ORDER BY id", """
                    id
                    1
                    4
                    5
                    """);
        });
    }

    @Test
    public void testNestedSymbolSubqueriesBindOnce() throws Exception {
        // binding a correlated query over a SYMBOL column decides that its block joins it, and the block joins what it
        // bound: a query binds as often as it is written, however deep it nests. The innermost query calls the probe
        assertMemoryLeak(() -> {
            createTables();
            final AtomicInteger bindings = new AtomicInteger();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("binding_probe", new ObjList<>(new FunctionFactoryDescriptor(new BindingProbe(bindings))));
            try {
                for (String predicate : new String[]{"IN", "NOT IN"}) {
                    int expected = 0;
                    for (int depth : new int[]{1, 2, 3, 6, 24}) {
                        String sql = "SELECT t0.s FROM t t0 WHERE binding_probe(t0.id) > 0";
                        for (int i = 1; i <= depth; i++) {
                            sql = "SELECT t" + i + ".s FROM t t" + i + " WHERE t" + i + ".s " + predicate + " (" + sql + " AND t" + (i - 1) + ".id = t" + i + ".id)";
                        }
                        bindings.set(0);
                        select(sql).close();
                        if (depth == 1) {
                            expected = bindings.get();
                            Assert.assertTrue(expected > 0);
                        }
                        Assert.assertEquals(predicate + " depth=" + depth, expected, bindings.get());
                    }
                }
            } finally {
                factories.remove("binding_probe");
            }
        });
    }

    @Test
    public void testNestedSymbolSubqueriesReadEnclosingBlocks() throws Exception {
        // over a SYMBOL column, the binding that decides how the block reads the query is the one it joins; over a
        // VARCHAR column of the same values the block binds the query as it joins it. Each query reads a block it nests
        // in, the one around it, one further out, or both, of a table, a join or a LATERAL body
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n AS (SELECT x::INT id, (x % 7)::INT g, (x % 5)::STRING::SYMBOL s, (x % 5)::VARCHAR v, (x % 3)::INT h FROM long_sequence(60))");
            final String[] queries = {
                    "SELECT a.id FROM n a WHERE a.%1$s IN (SELECT b.%1$s FROM n b WHERE b.id = a.g AND b.%1$s IN (SELECT c.%1$s FROM n c WHERE c.g = a.h)) ORDER BY 1",
                    "SELECT a.id FROM n a WHERE a.%1$s NOT IN (SELECT b.%1$s FROM n b WHERE b.g = a.g AND b.%1$s IN (SELECT c.%1$s FROM n c WHERE c.g = a.h AND c.h = b.h)) ORDER BY 1",
                    "SELECT a.id, b.id FROM n a JOIN n b ON a.id = b.g WHERE b.%1$s IN (SELECT c.%1$s FROM n c WHERE c.g = a.h AND c.h = b.h) ORDER BY 1, 2",
                    "SELECT a.id, l.id FROM n a JOIN LATERAL (SELECT b.id FROM n b WHERE b.g = a.g AND b.%1$s IN (SELECT c.%1$s FROM n c WHERE c.h = a.h AND c.g = b.h)) l ORDER BY 1, 2",
            };
            for (String query : queries) {
                final String expected = String.format(query, "v");
                printSql(expected);
                Assert.assertTrue(query + " returns too few rows to compare", sink.toString().lines().count() > 5);
                assertSqlCursors(expected, String.format(query, "s"));
            }
        });
    }

    @Test
    public void testNotExists() throws Exception {
        // DuckDB keeps 2, 4: it matches no NULL key
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    2
                    """);
        });
    }

    @Test
    public void testNotIn() throws Exception {
        // DuckDB keeps no row, as u yields a NULL, and keeps 2 without it, where NULL is not IN {1, 3} here
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a NOT IN (SELECT a FROM u) ORDER BY id", """
                    id
                    2
                    """);
            assertRows("SELECT id FROM t WHERE a NOT IN (SELECT a FROM u WHERE a IS NOT NULL) ORDER BY id", """
                    id
                    2
                    4
                    """);
        });
    }

    @Test
    public void testParallel() throws Exception {
        // the probes of the drivers of t, against the oracle of an inner join to the distinct keys, and of a LEFT join
        // to them that keeps the rows without a match
        final TestWorkerPool pool = new TestWorkerPool("semi-anti", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pt AS (SELECT x id, (x % 1_000)::INT k, timestamp_sequence('2024-01-01', 60_000_000) ts "
                    + "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE pu AS (SELECT (x * 3)::INT k, x % 5 b FROM long_sequence(400))", context);
            context.setQueryEngine(QueryEngine.BATCH);
            TestUtils.assertContains(explain(compiler, context, "SELECT id FROM pt WHERE k IN (SELECT k FROM pu)"), "Hash Semi Join |       |       4");
            TestUtils.assertSqlCursors(compiler, context,
                    "SELECT pt.id FROM pt JOIN (SELECT DISTINCT k FROM pu) d ON pt.k = d.k ORDER BY pt.id",
                    "SELECT id FROM pt WHERE k IN (SELECT k FROM pu) ORDER BY id", LOG);
            TestUtils.assertSqlCursors(compiler, context,
                    "SELECT pt.id FROM pt LEFT JOIN (SELECT DISTINCT k, 1 m FROM pu) d ON pt.k = d.k WHERE d.m IS NULL ORDER BY pt.id",
                    "SELECT id FROM pt WHERE k NOT IN (SELECT k FROM pu) ORDER BY id", LOG);
            TestUtils.assertSqlCursors(compiler, context,
                    "SELECT pt.id FROM pt JOIN (SELECT DISTINCT k FROM pu WHERE b < pu.k % 7) d ON pt.k = d.k ORDER BY pt.id",
                    "SELECT id FROM pt WHERE EXISTS (SELECT * FROM pu WHERE pu.k = pt.k AND pu.b < pt.k % 7) ORDER BY id", LOG);
            TestUtils.assertSqlCursors(compiler, context,
                    "SELECT pt.id FROM pt LEFT JOIN (SELECT DISTINCT k, 1 m FROM pu WHERE b < pu.k % 7) d ON pt.k = d.k WHERE d.m IS NULL ORDER BY pt.id",
                    "SELECT id FROM pt WHERE NOT EXISTS (SELECT * FROM pu WHERE pu.k = pt.k AND pu.b < pt.k % 7) ORDER BY id", LOG);
            context.setQueryEngine(QueryEngine.LEGACY);
        }, configuration, LOG));
    }

    @Test
    public void testParallelKeySets() throws Exception {
        // builds of 200_000 rows, which the key set partitions and finalizes on the workers: an INT key over a compact
        // range, which takes the bitmap, a sparse LONG key with NULLs, which takes the hash table, a key of two columns,
        // a VARCHAR key, and inputs that filters map the rows of; each against the oracle of inner and left joins to the
        // distinct matching ids, which keep NULL = NULL as the batch engine's joins do
        final TestWorkerPool pool = new TestWorkerPool("key-sets", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE kp AS (SELECT x id, (x % 30_011)::INT k,
                        CASE WHEN x % 97 = 0 THEN NULL ELSE x * 1_000_003 % 400_009 * 7_919_000_017 END l,
                        (x % 13)::INT c, (x % 5_003)::VARCHAR v, timestamp_sequence('2024-01-01', 6_000_000) ts
                    FROM long_sequence(150_000)) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE kb AS (SELECT (x * 3 % 40_000)::INT k,
                        CASE WHEN x % 89 = 0 THEN NULL ELSE x * 2 % 400_009 * 7_919_000_017 END l,
                        (x % 7)::INT c, (x * 2 % 9_000)::VARCHAR v, x % 10 b
                    FROM long_sequence(200_000))""", context);
            context.setQueryEngine(QueryEngine.BATCH);
            assertSemiAnti(compiler, context, "kb.k = kp.k", "true");
            assertSemiAnti(compiler, context, "kb.l = kp.l", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.c = kp.c", "true");
            assertSemiAnti(compiler, context, "kb.v = kp.v", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.b > 4", "kp.id % 3 = 0");
            // residuals a summary of each key decides, of INT and of LONG values with NULLs, and residuals the probes
            // evaluate over the candidate pairs of the build rows
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.c <> kp.c", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.c < kp.c", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kp.c <= kb.c", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.l <> kp.l", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.l > kp.l", "kp.id % 3 = 0");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.l >= kp.l", "true");
            assertSemiAnti(compiler, context, "kb.l = kp.l AND kb.k <> kp.k", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.v < kp.v", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.c + kb.b <> kp.c", "true");
            assertSemiAnti(compiler, context, "kb.k = kp.k AND kb.c <> kp.c AND kb.l < kp.l", "kp.id % 3 = 0");
            // a global count() over the probes counts the rows they select
            assertCount(compiler, context, "kb.k = kp.k");
            assertCount(compiler, context, "kb.k = kp.k AND kb.c < kp.c");
            assertCount(compiler, context, "kb.k = kp.k AND kb.v < kp.v");
            // the drivers build and probe a summary of the keys, and a set of rows whose pairs they filter
            final String summarized = explain(compiler, context, "SELECT count() FROM kp WHERE EXISTS (SELECT * FROM kb WHERE kb.k = kp.k AND kb.c < kp.c)");
            TestUtils.assertContains(summarized, "Hash Semi Join   |       |       4");
            TestUtils.assertContains(summarized, "Hash Build     |       |       4");
            TestUtils.assertContains(summarized, "operation 2 decides the filter from the minimum of _xQdbA1.c per key");
            TestUtils.assertContains(summarized, "operation 4 keeps a summary of its rows per key");
            final String paired = explain(compiler, context, "SELECT count() FROM kp WHERE NOT EXISTS (SELECT * FROM kb WHERE kb.k = kp.k AND kb.v < kp.v)");
            TestUtils.assertContains(paired, "Hash Anti Join   |       |       4");
            TestUtils.assertContains(paired, "filter: _xQdbA1.v < kp.v");
            Assert.assertFalse(paired, paired.contains("operation 2") || paired.contains("operation 4"));
            context.setQueryEngine(QueryEngine.LEGACY);
        }, configuration, LOG));
    }

    @Test
    public void testSameTableTwice() throws Exception {
        // the two sub-queries read t under names of their own; DuckDB keeps 1, 5, as NULL is IN no set there
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT id FROM t WHERE a IN (SELECT a FROM t WHERE id > 2) AND a NOT IN (SELECT a FROM t WHERE id = 3) ORDER BY id", """
                    id
                    1
                    4
                    5
                    """);
        });
    }

    @Test
    public void testSymbolAndVarchar() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the symbol tables of t and u differ: the filter translates the values of the set into the keys of t's; DuckDB
            // keeps 1, 5 and 2, 3
            assertRows("SELECT id FROM t WHERE s IN (SELECT s FROM u) ORDER BY id", """
                    id
                    1
                    4
                    5
                    """);
            assertRows("SELECT id FROM t WHERE s NOT IN (SELECT s FROM u) ORDER BY id", """
                    id
                    2
                    3
                    """);
            // DuckDB keeps 1, 4, 5
            assertRows("SELECT id FROM t WHERE v IN (SELECT v FROM u) ORDER BY id", """
                    id
                    1
                    3
                    4
                    5
                    """);
        });
    }

    @Test
    public void testSymbolSetFilter() throws Exception {
        // a SYMBOL column IN a sub-query that reads no column of the block filters by the set, which the scan may read
        // through an index; a correlated sub-query, or a column of another type, joins
        assertMemoryLeak(() -> {
            createTables();
            for (String sql : new String[]{"SELECT id FROM t WHERE s IN (SELECT s FROM u)", "SELECT id FROM t WHERE s NOT IN (SELECT s FROM u)"}) {
                final String plan = explainPlan(sql);
                Assert.assertFalse(plan, plan.contains("Join"));
                TestUtils.assertContains(plan, "IN (subquery #1)");
            }
            // DuckDB keeps 1, 5: NULL = NULL holds in the correlation and in the set
            assertRows("SELECT id FROM t WHERE s IN (SELECT s FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    1
                    4
                    5
                    """);
            assertRows("SELECT id FROM t WHERE s NOT IN (SELECT s FROM u WHERE u.a = t.a) ORDER BY id", """
                    id
                    2
                    3
                    """);
            TestUtils.assertContains(explainPlan("SELECT id FROM t WHERE s IN (SELECT s FROM u WHERE u.a = t.a)"),
                    "Hash Semi Join");
            TestUtils.assertContains(explainPlan("SELECT id FROM t WHERE v IN (SELECT v FROM u)"),
                    "Hash Semi Join");
            // over a join, the set filters the input of the column: u's rows with b > 10 hold x and w
            final String overJoin = "SELECT t.id FROM t JOIN u ON t.a = u.a WHERE t.s IN (SELECT s FROM u WHERE b > 10) ORDER BY t.id";
            assertRows(overJoin, """
                    id
                    1
                    1
                    5
                    5
                    """);
            final String plan = explainPlan(overJoin);
            Assert.assertFalse(plan, plan.contains("Semi"));
            TestUtils.assertContains(plan, "filter: t.s IN (subquery #1)");
        });
    }

    @Test
    public void testUncorrelatedExists() throws Exception {
        // DuckDB agrees: the sub-query holds a row or none, for every probe row alike
        assertMemoryLeak(() -> {
            createTables();
            final String all = """
                    id
                    1
                    2
                    3
                    4
                    5
                    """;
            assertRows("SELECT id FROM t WHERE EXISTS (SELECT a FROM u WHERE b > 50) ORDER BY id", all);
            assertRows("SELECT id FROM t WHERE NOT EXISTS (SELECT a FROM u WHERE b > 50) ORDER BY id", "id\n");
            assertRows("SELECT id FROM t WHERE EXISTS (SELECT a FROM u WHERE b > 100) ORDER BY id", "id\n");
            assertRows("SELECT id FROM t WHERE NOT EXISTS (SELECT a FROM u WHERE b > 100) ORDER BY id", all);
        });
    }

    private static void createTables() throws Exception {
        execute(T);
        execute(T_ROWS);
        execute(U);
        execute(U_ROWS);
    }

    /**
     * Asserts the count and the sum of the ids of the rows of kp that pass {@code filter} and have, or have not, a row
     * of kb that {@code condition} matches, against the distinct ids an inner join on {@code condition} matches.
     */
    private static void assertSemiAnti(SqlCompiler compiler, SqlExecutionContext context, String condition, String filter) throws Exception {
        final String matched = "SELECT DISTINCT kp.id mid FROM kp JOIN kb ON " + condition;
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        TestUtils.printSql(compiler, context, "SELECT count() n, sum(kp.id) s FROM kp JOIN (" + matched + ") m ON kp.id = m.mid WHERE " + filter, expected);
        TestUtils.printSql(compiler, context, "SELECT count() n, sum(id) s FROM kp WHERE " + filter + " AND EXISTS (SELECT * FROM kb WHERE " + condition + ")",
                actual);
        TestUtils.assertEquals(condition, expected, actual);
        expected.clear();
        actual.clear();
        TestUtils.printSql(compiler, context, "SELECT count() n, sum(kp.id) s FROM kp LEFT JOIN (" + matched + ") m ON kp.id = m.mid WHERE " + filter
                + " AND m.mid IS NULL", expected);
        TestUtils.printSql(compiler, context, "SELECT count() n, sum(id) s FROM kp WHERE " + filter
                + " AND NOT EXISTS (SELECT * FROM kb WHERE " + condition + ")", actual);
        TestUtils.assertEquals(condition, expected, actual);
    }

    /**
     * Asserts the global count() of the rows of kp that have, or have not, a row of kb that {@code condition} matches,
     * against the distinct ids an inner join on {@code condition} matches.
     */
    private static void assertCount(SqlCompiler compiler, SqlExecutionContext context, String condition) throws Exception {
        final String matched = "SELECT DISTINCT kp.id mid FROM kp JOIN kb ON " + condition;
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        TestUtils.printSql(compiler, context, "SELECT count() FROM kp JOIN (" + matched + ") m ON kp.id = m.mid", expected);
        TestUtils.printSql(compiler, context, "SELECT count() FROM kp WHERE EXISTS (SELECT * FROM kb WHERE " + condition + ")", actual);
        TestUtils.assertEquals(condition, expected, actual);
        expected.clear();
        actual.clear();
        TestUtils.printSql(compiler, context, "SELECT count() FROM kp LEFT JOIN (" + matched + ") m ON kp.id = m.mid WHERE m.mid IS NULL", expected);
        TestUtils.printSql(compiler, context, "SELECT count() FROM kp WHERE NOT EXISTS (SELECT * FROM kb WHERE " + condition + ")", actual);
        TestUtils.assertEquals(condition, expected, actual);
    }

    private static void assertKeySetRows(RecordCursorFactory factory, String expected) throws Exception {
        final StringSink rows = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), rows);
        }
        TestUtils.assertEquals(expected, rows);
    }

    /**
     * A breaker that cancels the query at its {@code cancelAt[0]}-th check, which it counts in {@code checks[0]}.
     */
    private static AtomicBooleanCircuitBreaker cancellingBreaker(long[] checks, long[] cancelAt) {
        return new AtomicBooleanCircuitBreaker(engine) {
            @Override
            public void statefulThrowExceptionIfTrippedNoThrottle() {
                if (++checks[0] == cancelAt[0]) {
                    cancel();
                }
                super.statefulThrowExceptionIfTrippedNoThrottle();
            }
        };
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        return plan.toString();
    }

    private static String explainPlan(String sql) throws Exception {
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        return plan.toString();
    }

    private void assertRows(String sql, String expected) throws Exception {
        assertQuery(sql).noRandomAccess().returns(expected);
    }

    private static void assertPlan(String sql, String expected) throws Exception {
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        TestUtils.assertEquals(expected, plan);
    }

    /**
     * {@code binding_probe(i)}: its argument; it counts how often a call of it binds.
     */
    private record BindingProbe(AtomicInteger bindings) implements HostFunctionFactory {

        @Override
        public int getResultType(IntList argTypes) {
            bindings.incrementAndGet();
            return ColumnType.INT;
        }

        @Override
        public String getSignature() {
            return "binding_probe(I)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration,
                                    SqlExecutionContext context) {
            return args.getQuick(0);
        }
    }
}
