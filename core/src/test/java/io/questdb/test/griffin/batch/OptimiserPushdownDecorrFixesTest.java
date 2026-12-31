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

import io.questdb.ParanoiaState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Regression and plan-preservation tests for SQL optimiser pushdown, cast substitution,
 * null-row evaluation, join regrouping, and lateral decorrelation fixes.
 */
public class OptimiserPushdownDecorrFixesTest extends AbstractCairoTest {

    @Test
    public void testCharNonNulledColumnOuterJoinAndConstantFolding() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, ch CHAR)");
            execute("INSERT INTO a VALUES (1, 'a'), (2, 'x'), (3, 'y'), (4, 'x'), (5, NULL)");
            execute("CREATE TABLE b (id INT, ch CHAR, v INT)");
            execute("INSERT INTO b VALUES (1, 'b', 0), (2, 'x', -1), (9, 'z', 5)");

            // Non-nulled a.ch must NOT be treated as NULL ('\0') during outer-join reduction
            assertQuery("SELECT a.id, a.ch, b.v FROM a LEFT JOIN b ON a.id = b.id WHERE a.ch = 'x' OR b.v > 0 ORDER BY a.id")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join")
                    .returns("""
                            id\tch\tv
                            2\tx\t-1
                            4\tx\tnull
                            """);

            assertQuery("SELECT a.id, a.ch, b.ch bch FROM a LEFT JOIN b ON a.id = b.id WHERE a.ch != b.ch ORDER BY a.id")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join")
                    .returns("""
                            id\tch\tbch
                            1\ta\tb
                            3\ty\t
                            4\tx\t
                            """);

            // a.ch = b.ch can match when a.ch is '\0' (row 5) and b is NULL-extended ('\0'), so LEFT JOIN must remain
            assertQuery("SELECT a.id, a.ch, b.ch bch FROM a LEFT JOIN b ON a.id = b.id WHERE a.ch = b.ch ORDER BY a.id")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join")
                    .returns("""
                            id\tch\tbch
                            2\tx\tx
                            5\t\t
                            """);

            // Plan preservation: truly null-extended b.ch comparisons MUST still reduce LEFT JOIN to INNER JOIN
            assertQuery("SELECT a.id, b.ch FROM a LEFT JOIN b ON a.id = b.id WHERE b.ch = 'x' ORDER BY a.id")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Left Join")
                    .returns("""
                            id\tch
                            2\tx
                            """);

            assertQuery("SELECT a.id, b.ch FROM a LEFT JOIN b ON a.id = b.id WHERE b.ch > 'a' ORDER BY a.id")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Left Join")
                    .returns("""
                            id\tch
                            1\tb
                            2\tx
                            """);

            // Constant folding during ConjunctSubstitution must NOT treat non-constant CHAR column as '\0'
            assertQuery("SELECT id, ch, target FROM (SELECT id, ch, 'a'::CHAR AS target FROM a) WHERE ch = target ORDER BY id")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: ch = 'a'")
                    .returns("""
                            id\tch\ttarget
                            1\ta\ta
                            """);

            assertQuery("SELECT id, ch, target FROM (SELECT id, ch, 'a'::CHAR AS target FROM a) WHERE ch != target ORDER BY id")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: ch != 'a'")
                    .returns("""
                            id\tch\ttarget
                            2\tx\ta
                            3\ty\ta
                            4\tx\ta
                            5\t\ta
                            """);

            assertQuery("SELECT id, ch, target FROM (SELECT id, ch, NULL::CHAR AS target FROM a) WHERE ch = target ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tch\ttarget
                            5\t\t
                            """);

            // Plan preservation: two distinct CHAR constants still fold to an empty scan in batch mode
            assertQuery("SELECT id FROM (SELECT id, 'a'::CHAR AS c1, 'b'::CHAR AS c2 FROM a) WHERE c1 = c2")
                    .noLeakCheck()
                    .withBatchPlanContaining("Empty Scan")
                    .returns("id\n");
        });
    }

    @Test
    public void testConjunctSubstitutionMismatchedCastTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, sym SYMBOL, i INT, b BYTE, s SHORT)");
            execute("INSERT INTO t VALUES (1, '01', 1, 1, 1), (2, '1', 42, 5, 5), (3, 'abc', NULL, 0, 0), (4, NULL, -2_147_483_647, -1, -10)");

            execute("CREATE TABLE t_num (id INT, sym SYMBOL, i INT)");
            execute("INSERT INTO t_num VALUES (1, '01', 1), (2, '1', 1), (3, '2', 2), (4, NULL, NULL)");

            execute("CREATE TABLE t_double (id INT, sym SYMBOL)");
            execute("INSERT INTO t_double VALUES (1, '1.5'), (2, '1.50'), (3, '2.0'), (4, NULL)");

            execute("CREATE TABLE t_ip (id INT, sym SYMBOL)");
            execute("INSERT INTO t_ip VALUES (1, '127.0.0.1'), (2, '10.0.0.1'), (3, NULL)");

            execute("CREATE TABLE t_uuid (id INT, sym SYMBOL)");
            execute("INSERT INTO t_uuid VALUES (1, '00000000-0000-0000-0000-000000000001'), (2, '00000000-0000-0000-0000-000000000002'), (3, NULL)");

            execute("CREATE TABLE t_date (id INT, sym SYMBOL)");
            execute("INSERT INTO t_date VALUES (1, '2024-01-01'), (2, '2024-01-02'), (3, NULL)");

            // SYMBOL -> VARCHAR/STRING compared to INT must NOT unwrap ('01' = 1 is TRUE!)
            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t_num) WHERE ss = 1 ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t01
                            2\t1
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::STRING AS ss FROM t_num) WHERE ss = 1 ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t01
                            2\t1
                            """);

            // SYMBOL -> VARCHAR compared to DOUBLE, FLOAT, DECIMAL, DATE, IPv4, UUID must compile and return exact rows
            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t_double) WHERE ss = 1.5::DOUBLE ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t1.5
                            2\t1.50
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t_double) WHERE ss = 1.5::FLOAT ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t1.5
                            2\t1.50
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::STRING AS ss FROM t_double) WHERE ss = 1.5::DOUBLE ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t1.5
                            2\t1.50
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t_ip) WHERE ss = '127.0.0.1'::IPv4 ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t127.0.0.1
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t_uuid) WHERE ss = '00000000-0000-0000-0000-000000000001'::UUID ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t00000000-0000-0000-0000-000000000001
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t_date) WHERE ss = '2024-01-01'::DATE ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tss
                            1\t2024-01-01
                            """);

            // INT -> LONG compared to STRING '-2147483648' must NOT unwrap to INT (which treats -2147483648 as INT_NULL!)
            assertQuery("SELECT id, il FROM (SELECT id, i::LONG AS il FROM t) WHERE il = '-2147483648' ORDER BY id")
                    .noLeakCheck()
                    .returns("id\til\n");

            assertQuery("SELECT id, il FROM (SELECT id, i::LONG AS il FROM t) WHERE il != '-2147483648' ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\til
                            1\t1
                            2\t42
                            3\tnull
                            4\t-2147483647
                            """);

            assertQuery("SELECT id, il FROM (SELECT id, i::LONG AS il FROM t) WHERE il = -2_147_483_648L ORDER BY id")
                    .noLeakCheck()
                    .returns("id\til\n");

            // Mixed-family column casts must NOT unwrap across text and integer (QuestDB NULL = NULL is TRUE for row 4)
            assertQuery("SELECT id FROM (SELECT id, sym::VARCHAR AS ss, i::LONG AS il FROM t_num) WHERE ss = il ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            2
                            3
                            4
                            """);

            // Plan preservation: compatible same-family unwraps MUST still push directly onto base columns in batch mode
            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t) WHERE ss = 'abc'")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: sym = 'abc'")
                    .returns("""
                            id\tss
                            3\tabc
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::STRING AS ss FROM t) WHERE ss = 'abc'")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: sym = 'abc'")
                    .returns("""
                            id\tss
                            3\tabc
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t) WHERE ss IS NULL")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: sym IS NULL")
                    .returns("""
                            id\tss
                            4\t
                            """);

            assertQuery("SELECT id, ss FROM (SELECT id, sym::VARCHAR AS ss FROM t) WHERE ss IN ('01', 'abc') ORDER BY id")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: sym IN ('01', 'abc')")
                    .returns("""
                            id\tss
                            1\t01
                            3\tabc
                            """);

            assertQuery("SELECT id, il FROM (SELECT id, i::LONG AS il FROM t) WHERE il = 42L")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: i = 42")
                    .returns("""
                            id\til
                            2\t42
                            """);

            assertQuery("SELECT id, il FROM (SELECT id, i::LONG AS il FROM t) WHERE il IN (1L, 42L) ORDER BY id")
                    .noLeakCheck()
                    .withBatchPlanContaining("Table Scan", "filter: i::LONG IN (1, 42)")
                    .returns("""
                            id\til
                            1\t1
                            2\t42
                            """);

            assertQuery("SELECT id, bs FROM (SELECT id, b::SHORT AS bs FROM t) WHERE bs = 5")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: b = 5")
                    .returns("""
                            id\tbs
                            2\t5
                            """);
        });
    }

    @Test
    public void testCorrelatedGroupingSetsWithWindowRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k INT)");
            execute("INSERT INTO a VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE b (k INT, g INT, v INT)");
            execute("INSERT INTO b VALUES (10, 1, 5), (10, 2, 15), (20, 1, 30)");

            final String expectedError = "correlated GROUPING SETS are not supported with LATERAL";
            for (String sql : new String[]{
                    "SELECT a.id, l.g, l.s, l.r FROM a CROSS JOIN LATERAL (SELECT b.g, sum(b.v) s, rank() OVER (ORDER BY sum(b.v)) r FROM b WHERE b.k = a.k GROUP BY ROLLUP(b.g)) l",
                    "SELECT a.id, l.g, l.s, l.r FROM a LEFT JOIN LATERAL (SELECT b.g, sum(b.v) s, sum(sum(b.v)) OVER () r FROM b WHERE b.k = a.k GROUP BY CUBE(b.g)) l ON true",
                    "SELECT a.id, l.g, l.s, l.r FROM a CROSS JOIN LATERAL (SELECT b.g, sum(b.v) s, rank() OVER (ORDER BY sum(b.v)) r FROM b WHERE b.k = a.k GROUP BY GROUPING SETS ((b.g), ())) l",
                    "SELECT a.id, l.oid, l.r FROM a CROSS JOIN LATERAL (SELECT a.id oid, b.g, sum(b.v) s, rank() OVER (ORDER BY sum(b.v)) r FROM b GROUP BY ROLLUP(b.g)) l",
                    "SELECT a.id, l.r FROM a CROSS JOIN LATERAL (SELECT b.g, sum(b.v) s, rank() OVER (PARTITION BY a.k ORDER BY sum(b.v)) r FROM b GROUP BY ROLLUP(b.g)) l"
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .failsWith(expectedError);
            }

            // Non-regression: uncorrelated ROLLUP + window inside LATERAL still succeeds
            assertQuery("""
                    SELECT a.id, l.g, l.s, l.r
                    FROM a
                    CROSS JOIN LATERAL (
                        SELECT b.g, sum(b.v) s, rank() OVER (ORDER BY sum(b.v)) r
                        FROM b
                        GROUP BY ROLLUP(b.g)
                    ) l
                    ORDER BY a.id, l.s
                    """)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tg\ts\tr
                            1\t2\t15\t1
                            1\t1\t35\t2
                            1\tnull\t50\t3
                            2\t2\t15\t1
                            2\t1\t35\t2
                            2\tnull\t50\t3
                            """);

            // Non-regression: correlated plain GROUP BY + window inside LATERAL still succeeds
            assertQuery("""
                    SELECT a.id, l.g, l.s, l.r
                    FROM a
                    CROSS JOIN LATERAL (
                        SELECT b.g, sum(b.v) s, rank() OVER (ORDER BY sum(b.v)) r
                        FROM b
                        WHERE b.k = a.k
                        GROUP BY b.g
                    ) l
                    ORDER BY a.id, l.g
                    """)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tg\ts\tr
                            1\t1\t5\t1
                            1\t2\t15\t2
                            2\t1\t30\t1
                            """);
        });
    }

    @Test
    public void testCorrelationOuterAliasRespectsExecutionOrder() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE o (id INT, k INT)");
                execute("INSERT INTO o VALUES (1, 10), (2, 20)");
                execute("CREATE TABLE a (id INT, k INT)");
                execute("INSERT INTO a VALUES (1, 10), (2, 20)");
                execute("CREATE TABLE b (id INT, k INT)");
                execute("INSERT INTO b VALUES (1, 10), (3, 30)");
                execute("CREATE TABLE c (id INT, k INT, v INT)");
                execute("INSERT INTO c VALUES (1, 10, 100), (2, 20, 200)");

                // Inner join declared [a, b, l] but executed [a, l, b]: l must NOT alias o.k to b.k
                assertQuery("""
                        SELECT o.id, j.aid, j.bid, j.cv
                        FROM o
                        CROSS JOIN LATERAL (
                            SELECT /*+ LEADING(a l b) */ a.id aid, b.id bid, l.v cv
                            FROM a
                            JOIN b ON a.id = b.id
                            CROSS JOIN LATERAL (SELECT c.v FROM c WHERE c.k = o.k) l
                            WHERE b.k = o.k
                        ) j
                        ORDER BY o.id, j.aid, j.bid, j.cv
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                id\taid\tbid\tcv
                                1\t1\t1\t100
                                """);

                // Same execution-order reordering with LEFT JOIN b: unmatched o.id=2 must still resolve o.k = 20
                assertQuery("""
                        SELECT o.id, j.aid, j.bid, j.cv
                        FROM o
                        CROSS JOIN LATERAL (
                            SELECT /*+ LEADING(a l b) */ a.id aid, b.id bid, l.v cv
                            FROM a
                            LEFT JOIN b ON a.id = b.id AND b.k = o.k
                            CROSS JOIN LATERAL (SELECT c.v FROM c WHERE c.k = o.k) l
                            WHERE a.id = o.id
                        ) j
                        ORDER BY o.id, j.aid, j.bid, j.cv
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                id\taid\tbid\tcv
                                1\t1\t1\t100
                                2\t2\tnull\t200
                                """);

                // Master-nulling RIGHT JOIN between a (a.k = o.k) and l: l must NOT alias o.k to NULL-extended a.k
                assertQuery("""
                        SELECT o.id, j.bid, j.cv
                        FROM o
                        CROSS JOIN LATERAL (
                            SELECT b.id bid, l.v cv
                            FROM (SELECT id, k FROM a WHERE a.k = o.k) s
                            RIGHT JOIN b ON s.id = b.id
                            CROSS JOIN LATERAL (SELECT c.v FROM c WHERE c.k = o.k) l
                        ) j
                        ORDER BY o.id, j.bid, j.cv
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                id\tbid\tcv
                                1\t1\t100
                                1\t3\t100
                                2\t1\t200
                                2\t3\t200
                                """);

                // Valid outer alias ordered before l continues to work
                assertQuery("""
                        SELECT o.id, j.aid, j.cv
                        FROM o
                        CROSS JOIN LATERAL (
                            SELECT a.id aid, l.v cv
                            FROM a
                            CROSS JOIN LATERAL (SELECT c.v FROM c WHERE c.k = o.k) l
                            WHERE a.k = o.k
                        ) j
                        ORDER BY o.id, j.aid, j.cv
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                id\taid\tcv
                                1\t1\t100
                                2\t2\t200
                                """);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testDecorrelationTemporalPrefixWithUnstableInput() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
                execute("""
                        INSERT INTO t1 VALUES
                        (1, '2024-01-01T00:00:01Z'),
                        (2, '2024-01-01T00:00:02Z'),
                        (3, '2024-01-01T00:00:03Z'),
                        (4, '2024-01-01T00:00:04Z')
                        """);
                execute("CREATE TABLE t2 (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
                execute("""
                        INSERT INTO t2 VALUES
                        (1, 1, '2024-01-01T00:00:01Z'),
                        (2, 2, '2024-01-01T00:00:02Z'),
                        (3, 3, '2024-01-01T00:00:03Z'),
                        (4, 4, '2024-01-01T00:00:04Z')
                        """);
                execute("CREATE TABLE u (k INT)");
                execute("INSERT INTO u VALUES (1), (2), (3), (4)");

                // Leading unstable input of ASOF JOIN followed by LATERAL reading both inputs (triggers copyPrefix)
                final String leadingUnstableSql = """
                        SELECT s.id, s.r, l.r2, l.c
                        FROM (SELECT id, rnd_int(0, 1_000_000, 0) r, ts FROM t1) s
                        ASOF JOIN t2
                        CROSS JOIN LATERAL (SELECT s.r r2, count() c FROM u WHERE u.k <= t2.v AND s.r >= 0) l
                        ORDER BY s.id
                        """;
                assertUnstableTemporalPrefixResult(leadingUnstableSql);

                // Temporal slave unstable input of ASOF JOIN followed by LATERAL reading both inputs
                final String slaveUnstableSql = """
                        SELECT t1.id, s2.r, l.r2, l.c
                        FROM t1
                        ASOF JOIN (SELECT id, rnd_int(0, 1_000_000, 0) r, ts FROM t2) s2
                        CROSS JOIN LATERAL (SELECT s2.r r2, count() c FROM u WHERE u.k <= t1.id AND s2.r >= 0) l
                        ORDER BY t1.id
                        """;
                assertUnstableTemporalPrefixResult(slaveUnstableSql);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testFallibleHoistEarlierJoinConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT, s VARCHAR)");
            execute("INSERT INTO a VALUES (1, 10, '50'), (2, 20, 'bad')");
            execute("CREATE TABLE b (id INT, v INT)");
            execute("INSERT INTO b VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE c (id INT, v INT)");
            execute("INSERT INTO c VALUES (1, 10), (2, 99)");

            // av + cv = 20 filters at step c before as_col > bv runs; hoisting as_col > bv to step b would crash on 'bad'
            assertQuery("""
                    SELECT id
                    FROM (
                        SELECT a.id, a.v av, a.s as_col, b.v bv, c.v cv
                        FROM a
                        JOIN b ON a.id = b.id
                        JOIN c ON a.id = c.id
                    )
                    WHERE av + cv = 20 AND as_col > bv
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            """);

            assertQuery("""
                    SELECT id
                    FROM (
                        SELECT a.id, a.v av, a.s as_col, b.v bv, c.id cid, c.v cv
                        FROM a
                        JOIN b ON a.id = b.id
                        LEFT JOIN c ON a.id = c.id
                    )
                    WHERE (av + cv = 20 OR cid = 999) AND as_col > bv
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            """);

            // Plan preservation: infallible av + bv > 15 still hoists ahead of c in batch mode
            assertQuery("""
                    SELECT id
                    FROM (
                        SELECT a.id, a.v av, b.v bv, c.v cv
                        FROM a
                        JOIN b ON a.id = b.id
                        JOIN c ON a.id = c.id
                    )
                    WHERE av + cv = 20 AND av + bv > 15
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: a.v + b.v > 15")
                    .returns("""
                            id
                            1
                            """);
        });
    }

    @Test
    public void testFalliblePushDownBelowComputedProjectionAndAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, flag INT, s VARCHAR)");
            execute("INSERT INTO t VALUES (1, 1, 1, '12.50'), (2, 2, 0, 'bad')");

            // d > 0m looks infallible on DECIMAL column d, but substituting d -> s::DECIMAL(6, 2) is fallible
            assertQuery("""
                    SELECT id, d
                    FROM (SELECT id, CASE WHEN rnd_int(0, 1, 0) >= 0 THEN flag ELSE 0 END AS g, s::DECIMAL(6, 2) AS d FROM t)
                    WHERE g = 1 AND d > 0m
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\td
                            1\t12.50
                            """);

            // Fallible conjunct after kept aggregate filter must NOT move below GROUP BY
            assertQuery("""
                    SELECT sk, cnt
                    FROM (SELECT s AS sk, max(flag) AS mf, count() AS cnt FROM t GROUP BY s)
                    WHERE mf = 1 AND sk::DECIMAL(6, 2) > 0m
                    ORDER BY sk
                    """)
                    .noLeakCheck()
                    .returns("""
                            sk\tcnt
                            12.50\t1
                            """);

            // Plan preservation: infallible computed projection predicate still pushes below ProjectPlan
            assertQuery("""
                    SELECT id, y
                    FROM (SELECT id, CASE WHEN rnd_int(0, 1, 0) >= 0 THEN flag ELSE 0 END AS g, k * 2 AS y FROM t)
                    WHERE g = 1 AND y > 0
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: k * 2 > 0")
                    .returns("""
                            id\ty
                            1\t2
                            """);
        });
    }

    @Test
    public void testFalliblePushSingleSourceJoinFilterAndSemiAnti() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT, s VARCHAR)");
            execute("INSERT INTO a VALUES (1, 10, '150'), (2, 20, 'bad'), (3, 30, 'bad')");
            execute("CREATE TABLE b (id INT, v INT, s VARCHAR)");
            execute("INSERT INTO b VALUES (1, 10, '200'), (2, 99, 'zz')");

            // Kept multi-table conjunct before fallible single-source conjunct must NOT push fallible conjunct ahead
            assertQuery("""
                    SELECT id, bid
                    FROM (SELECT a.id, a.v av, a.s as_col, b.id bid, b.v bv FROM a INNER JOIN b ON a.id = b.id)
                    WHERE (CASE WHEN rnd_int(0, 1, 0) >= 0 THEN av + bv = 20 ELSE false END) AND as_col > 100
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t1
                            """);

            assertQuery("""
                    SELECT id, bid
                    FROM (SELECT a.id, a.s as_col, b.id bid, b.v bv FROM a LEFT JOIN b ON a.id = b.id)
                    WHERE (id = 1 OR bv = 10) AND as_col > 100
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t1
                            """);

            assertQuery("SELECT a.id, b.id bid FROM a RIGHT JOIN b ON a.id = b.id WHERE a.v + b.v = 20 AND b.s > 100 ORDER BY a.id")
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t1
                            """);

            // Fallible outer conjunct must NOT push past SEMI / ANTI join that drops failing rows
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                assertQuery("SELECT id, s FROM (SELECT a.id, a.s FROM a WHERE a.id IN (SELECT b.id FROM b WHERE b.v = 10)) WHERE s > 100 ORDER BY id")
                        .noLeakCheck()
                        .withBatchPlanContaining("Semi Join")
                        .returns("""
                                id\ts
                                1\t150
                                """);

                assertQuery("SELECT id, s FROM (SELECT a.id, a.s FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND b.v = 10)) WHERE s > 100 ORDER BY id")
                        .noLeakCheck()
                        .withBatchPlanContaining("Semi Join")
                        .returns("""
                                id\ts
                                1\t150
                                """);

                assertQuery("SELECT id, s FROM (SELECT a.id, a.s FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND b.id >= 2) AND a.id <= 2) WHERE s > 100 ORDER BY id")
                        .noLeakCheck()
                        .withBatchPlanContaining("Anti Join")
                        .returns("""
                                id\ts
                                1\t150
                                """);

                assertQuery("SELECT id, s FROM (SELECT a.id, a.s FROM a WHERE a.id NOT IN (SELECT b.id FROM b WHERE b.id >= 2) AND a.id <= 2) WHERE s > 100 ORDER BY id")
                        .noLeakCheck()
                        .withBatchPlanContaining("Anti Join")
                        .returns("""
                                id\ts
                                1\t150
                                """);
            }

            // Plan preservation: infallible predicates STILL push into base scans across INNER, LEFT, SEMI joins
            assertQuery("SELECT a.id, b.id bid FROM a INNER JOIN b ON a.id = b.id WHERE a.v = b.v AND a.id = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("filter: a.id = 1")
                    .returns("""
                            id\tbid
                            1\t1
                            """);

            assertQuery("SELECT a.id, b.id bid FROM a LEFT JOIN b ON a.id = b.id WHERE (a.id = 1 OR b.v = 10) AND a.v = 10")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("filter: a.v = 10")
                    .returns("""
                            id\tbid
                            1\t1
                            """);

            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                assertQuery("SELECT id FROM (SELECT a.id, a.v FROM a WHERE a.id IN (SELECT b.id FROM b)) WHERE v = 10")
                        .noLeakCheck()
                        .withBatchPlanContaining("Semi Join", "filter: a.v = 10")
                        .returns("""
                                id
                                1
                                """);
            }
        });
    }

    @Test
    public void testJoinRegroupingPreservesFallibleUnstableAndObservedOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k INT)");
            execute("INSERT INTO a VALUES (1, 10)");
            execute("CREATE TABLE b (id INT, k INT, v INT, s VARCHAR)");
            execute("INSERT INTO b VALUES (1, 10, 5, '50'), (2, 20, 6, 'bad')");
            execute("CREATE TABLE c (id INT, k INT, w INT)");
            execute("INSERT INTO c VALUES (1, 10, 5), (2, 20, 6)");

            // Fallible conjunct over (b, c) must stay above a JOIN (b JOIN c) so row b.id=2 ('bad') is dropped by a first
            assertQuery("""
                    SELECT /*+ LEADING(a (b c)) */ a.id, b.id bid, c.id cid
                    FROM a
                    JOIN b ON a.k = b.k
                    JOIN c ON b.k = c.k
                    WHERE b.s > c.w
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tcid
                            1\t1\t1
                            """);

            // Fallible barrier ON residual in nested run must not evaluate on unmatched rows of a
            assertQuery("""
                    SELECT /*+ LEADING(a (b c)) */ a.id, b.id bid, c.id cid
                    FROM a
                    JOIN b ON a.k = b.k
                    LEFT JOIN c ON b.k = c.k AND b.s > c.w
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tcid
                            1\t1\t1
                            """);

            // Observed predicate must execute only for rows surviving the join with a (1 row, not 2)
            final String observedSql = """
                    SELECT /*+ LEADING(a (b c)) */ a.id, b.id bid, c.id cid
                    FROM a
                    JOIN b ON a.k = b.k
                    JOIN c ON b.k = c.k
                    WHERE test_latched_counter() AND b.v + c.w > 0
                    """;
            TestLatchedCounterFunctionFactory.reset(null);
            int rowCount = 0;
            try (RecordCursorFactory factory = select(observedSql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    rowCount++;
                }
            }
            Assert.assertEquals(1, rowCount);
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                Assert.assertEquals(1, TestLatchedCounterFunctionFactory.getCount());
            }

            // Plan preservation: infallible group-only conjunct b.v + c.w > 5 still pushes into nested (b JOIN c)
            assertQuery("""
                    SELECT /*+ LEADING(a (b c)) */ a.id, b.id bid, c.id cid
                    FROM a
                    JOIN b ON a.k = b.k
                    JOIN c ON b.k = c.k
                    WHERE b.v + c.w > 5
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: v + w > 5")
                    .returns("""
                            id\tbid\tcid
                            1\t1\t1
                            """);
        });
    }

    @Test
    public void testNullRowEvaluatorFallibleCallOnShort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT)");
            execute("INSERT INTO a VALUES (1), (2)");
            execute("CREATE TABLE b (id INT, sh SHORT)");
            execute("INSERT INTO b VALUES (1, 1)");

            // 1m / b.sh is fallible on SHORT 0 (the NULL-extended value): NullRowEvaluator must NOT evaluate it at compile time
            assertQuery("SELECT a.id, b.sh FROM a LEFT JOIN b ON a.id = b.id WHERE a.id = 1 AND 1m / b.sh > 0m ORDER BY a.id")
                    .noLeakCheck()
                    .returns("""
                            id\tsh
                            1\t1
                            """);

            // Plan preservation: infallible comparison on SHORT still reduces LEFT JOIN to INNER JOIN
            assertQuery("SELECT a.id, b.sh FROM a LEFT JOIN b ON a.id = b.id WHERE b.sh = 1 ORDER BY a.id")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Left Join")
                    .returns("""
                            id\tsh
                            1\t1
                            """);

            // Plan preservation: null-propagating geo_distance_meters still reduces LEFT JOIN to INNER JOIN
            execute("CREATE TABLE g (id INT, lat DOUBLE, lon DOUBLE)");
            execute("INSERT INTO g VALUES (1, 0.0, 0.0)");
            assertQuery("SELECT a.id, g.lat FROM a LEFT JOIN g ON a.id = g.id WHERE geo_distance_meters(g.lat, g.lon, 0.0, 0.0) < 500000 ORDER BY a.id")
                    .noLeakCheck()
                    .withPlanNotContaining("Outer Join")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Left Join")
                    .returns("""
                            id\tlat
                            1\t0.0
                            """);
        });
    }

    private void assertUnstableTemporalPrefixResult(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record record = cursor.getRecord();
            int expectedId = 1;
            while (cursor.hasNext()) {
                Assert.assertEquals(expectedId, record.getInt(0));
                Assert.assertEquals("unstable prefix value must match across domain and master", record.getInt(1), record.getInt(2));
                Assert.assertEquals(expectedId, record.getLong(3));
                expectedId++;
            }
            Assert.assertEquals(5, expectedId);
        }
    }
}
