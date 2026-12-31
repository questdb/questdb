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

import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Pins that a LATERAL body whose columns the WHERE clause equates with an outer column reads the
 * outer table once: every other reference to that outer column reads the equated column instead.
 */
public class LateralEqualityChainCompileTest extends AbstractCairoTest {
    @Test
    public void testColumnTypesAndMixedTypeBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE o (
                        id INT,
                        ki INT,
                        kl LONG,
                        kv VARCHAR,
                        ks STRING,
                        ky SYMBOL,
                        kd DOUBLE,
                        kt TIMESTAMP,
                        ku UUID,
                        kdec DECIMAL(10, 2)
                    )
                    """);
            execute("""
                    CREATE TABLE t (
                        id INT,
                        i1 INT, i2 INT, i3 INT,
                        l1 LONG, l2 LONG,
                        v1 VARCHAR, v2 VARCHAR,
                        s1 STRING, s2 STRING,
                        y1 SYMBOL, y2 SYMBOL,
                        d1 DOUBLE, d2 DOUBLE,
                        t1 TIMESTAMP, t2 TIMESTAMP,
                        u1 UUID, u2 UUID,
                        dec1 DECIMAL(10, 2), dec2 DECIMAL(10, 2)
                    )
                    """);
            execute("""
                    INSERT INTO o VALUES
                    (1, 10, 100L, 'alpha', 'str1', 'SYM1', 1.5, '2024-01-01T00:00:00.000000Z', '11111111-1111-1111-1111-111111111111', 12.34m),
                    (2, null, null, null, null, null, null, null, null, null),
                    (3, -2147483647, -9223372036854775807L, '', '', 'SYM2', -0.0, '1969-12-31T23:59:59.000000Z', '22222222-2222-2222-2222-222222222222', -99999999.99m)
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (10, 10, 10, 10, 100L, 100L, 'alpha', 'alpha', 'str1', 'str1', 'SYM1', 'SYM1', 1.5, 1.5, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z', '11111111-1111-1111-1111-111111111111', '11111111-1111-1111-1111-111111111111', 12.34m, 12.34m),
                    (11, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
                    (12, -2147483647, -2147483647, -2147483647, -9223372036854775807L, -9223372036854775807L, '', '', '', '', 'SYM2', 'SYM2', -0.0, -0.0, '1969-12-31T23:59:59.000000Z', '1969-12-31T23:59:59.000000Z', '22222222-2222-2222-2222-222222222222', '22222222-2222-2222-2222-222222222222', -99999999.99m, -99999999.99m)
                    """);

            // Same-type equality chains, for every supported column type.
            final String[][] sameTypeCases = {
                    {"ki", "i1", "i2"},
                    {"kl", "l1", "l2"},
                    {"kv", "v1", "v2"},
                    {"ks", "s1", "s2"},
                    {"ky", "y1", "y2"},
                    {"kd", "d1", "d2"},
                    {"kt", "t1", "t2"},
                    {"ku", "u1", "u2"},
                    {"kdec", "dec1", "dec2"},
            };
            for (String[] tc : sameTypeCases) {
                final String sql = "SELECT o.id, l.tid, l.n FROM o JOIN LATERAL ("
                        + "SELECT t.id tid, count(*) n FROM t "
                        + "WHERE t." + tc[1] + " = t." + tc[2]
                        + " AND t." + tc[1] + " = o." + tc[0]
                        + " AND t." + tc[2] + " = o." + tc[0]
                        + " GROUP BY t.id) l ORDER BY 1, 2";
                assertOuterTableScanCount(sql, "o", 1);
                assertQuery(sql)
                        .noLeakCheck()
                        .returns("""
                                id\ttid\tn
                                1\t10\t1
                                2\t11\t1
                                3\t12\t1
                                """);
            }

            // INT = LONG = INT: the two key columns still have the outer column's type.
            final String mixedIntLongSql = """
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t
                        WHERE t.i1 = t.l1 AND t.l1 = t.i2
                          AND t.i1 = o.ki AND t.i2 = o.ki
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(mixedIntLongSql, "o", 1);
            assertQuery(mixedIntLongSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            2\t11\t1
                            """);

            // VARCHAR = STRING = VARCHAR.
            final String mixedVarcharStringSql = """
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t
                        WHERE t.v1 = t.s1 AND t.s1 = t.v2
                          AND t.v1 = o.kv AND t.v2 = o.kv
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(mixedVarcharStringSql, "o", 1);
            assertQuery(mixedVarcharStringSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            2\t11\t1
                            3\t12\t1
                            """);

            // Mixed INT = DOUBLE outer equality, multi-table DOUBLE lateral joins, and nested
            // DOUBLE lateral alias: both legacy and batch must agree on rows and avoid extra outer
            // scans whenever all DOUBLE equalities are in WHERE/post-join filters.
            assertQuery("""
                    SELECT o.id, l.tid
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid
                        FROM t
                        WHERE t.i1 = o.kd
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\ttid
                            2\t11
                            """);

            final String multiTableDoubleSql = """
                    SELECT o.id, l.id1, l.id2
                    FROM o
                    JOIN LATERAL (
                        SELECT t1.id id1, t2.id id2
                        FROM t t1
                        LEFT JOIN t t2 ON t2.d1 = o.kd
                        WHERE t1.d1 = o.kd
                    ) l
                    ORDER BY 1, 2, 3
                    """;
            // CorrelationKeyProjection rewrites WHERE/post-join filters, not LEFT JOIN ON residuals, so batch keeps a domain scan here.
            if (!isBatchEngine()) {
                assertOuterTableScanCount(multiTableDoubleSql, "o", 1);
            }
            assertQuery(multiTableDoubleSql)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tid1\tid2
                            1\t10\t10
                            2\t11\t11
                            3\t12\t12
                            """);

            final String multiTableInnerDoubleSql = """
                    SELECT o.id, l.id1, l.id2
                    FROM o
                    JOIN LATERAL (
                        SELECT t1.id id1, t2.id id2
                        FROM t t1
                        CROSS JOIN t t2
                        WHERE t1.d1 = o.kd AND t2.d1 = o.kd
                    ) l
                    ORDER BY 1, 2, 3
                    """;
            assertOuterTableScanCount(multiTableInnerDoubleSql, "o", 1);
            assertQuery(multiTableInnerDoubleSql)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tid1\tid2
                            1\t10\t10
                            2\t11\t11
                            3\t12\t12
                            """);

            final String nestedDoubleAliasSql = """
                    SELECT o.id, l.id1, l.id2, l.id3
                    FROM o
                    JOIN LATERAL (
                        SELECT t1.id id1, t2.id id2, l2.id3
                        FROM t t1
                        JOIN t t2 ON t1.id = t2.id
                        JOIN LATERAL (
                            SELECT t3.id id3
                            FROM t t3
                            WHERE t3.d1 = o.kd
                        ) l2
                        WHERE t2.d1 = o.kd
                    ) l
                    ORDER BY 1, 2, 3, 4
                    """;
            assertOuterTableScanCount(nestedDoubleAliasSql, "o", 1);
            assertQuery(nestedDoubleAliasSql)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tid1\tid2\tid3
                            1\t10\t10\t10
                            2\t11\t11\t11
                            3\t12\t12\t12
                            """);
        });
    }

    @Test
    public void testDeepAndChain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 7), (2, NULL)");
            createWideTable("t_deep", 16);
            execute("INSERT INTO t_deep VALUES (10, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 99)");
            execute("INSERT INTO t_deep VALUES (11, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 99)");

            // A 1,500-conjunct AND chain that repeats its equalities.
            final int totalEqualities = 1_500;
            final StringBuilder sql = new StringBuilder(
                    "SELECT o.id, l.tid, l.n FROM o JOIN LATERAL (SELECT t.id tid, count(*) n FROM t_deep t WHERE "
            );
            for (int i = 0; i < totalEqualities; i++) {
                if (i > 0) {
                    sql.append(" AND ");
                }
                final int col = i % 16;
                sql.append("t.c").append(col).append(" = t.c").append(col + 1);
            }
            sql.append(" AND t.c0 = o.k AND t.c16 = o.k GROUP BY t.id) l ORDER BY 1, 2");

            assertOuterTableScanCount(sql.toString(), "o", 1);
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t11\t1
                            """);
        });
    }

    @Test
    public void testJoinTypesSubqueriesUnqualifiedAndNestedLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE o2 (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT, y INT, flag BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE b (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE c (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO o VALUES
                    (1, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, NULL, '2024-01-01T00:01:00.000000Z')
                    """);
            execute("INSERT INTO o2 VALUES (1, 1), (2, NULL)");
            execute("""
                    INSERT INTO a VALUES
                    (10, 1, 1, true, '2024-01-01T00:00:00.000000Z'),
                    (11, NULL, NULL, true, '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO b VALUES
                    (20, 1, '2024-01-01T00:00:00.000000Z'),
                    (21, NULL, '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO c VALUES
                    (30, 1, '2024-01-01T00:00:00.000000Z'),
                    (31, NULL, '2024-01-01T00:01:00.000000Z')
                    """);

            // 1. CROSS JOIN with WHERE equality equates a.x and b.x.
            final String crossSql = """
                    SELECT o.id, l.aid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT a.id aid, count(*) n
                        FROM a CROSS JOIN b
                        WHERE a.x = b.x AND a.x = o.x AND b.x = o.x
                        GROUP BY a.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(crossSql, "o", 1);
            assertQuery(crossSql)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 2. INNER JOINs with and without an alias, no WHERE clause.
            final String onOnlySql = """
                    SELECT o.id, l.aid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT a.id aid, count(*) n
                        FROM a JOIN b ON b.x = a.x JOIN b b2 ON b2.x = b.x
                        WHERE a.x = o.x AND b2.x = o.x
                        GROUP BY a.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(onOnlySql, "o", 1);
            assertQuery(onOnlySql)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 3. LEFT JOIN: the WHERE clause equates both sides with the outer column.
            final String leftSql = """
                    SELECT o.id, l.aid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT a.id aid, count(*) n
                        FROM a LEFT JOIN b ON b.x = a.x
                        WHERE a.x = b.x AND a.x = o.x AND b.x = o.x
                        GROUP BY a.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(leftSql, "o", 1);
            assertQuery(leftSql)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 4. INNER JOIN next to ASOF, LT, RIGHT, FULL and SPLICE JOIN and UNNEST.
            final String[] extraJoins = {
                    "LEFT JOIN c ON c.x = a.x",
                    "ASOF JOIN c ON (x)",
                    "LT JOIN c ON (x)",
                    "RIGHT JOIN c ON c.x = a.x",
                    "FULL JOIN c ON c.x = a.x",
                    "CROSS JOIN UNNEST(ARRAY[1, 2]) u(v)",
            };
            for (String extra : extraJoins) {
                final String sql = "SELECT o.id, l.n FROM o JOIN LATERAL ("
                        + "SELECT count(*) n FROM a JOIN b ON b.x = a.x " + extra
                        + " WHERE a.x = o.x AND b.x = o.x GROUP BY a.id) l ORDER BY 1, 2";
                assertOuterTableScanCount(sql, "o", 1);
            }

            // SPLICE JOIN requires a direct timestamped table on the left.
            final String spliceSql = """
                    SELECT o.id, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT count(*) n
                        FROM a SPLICE JOIN c
                        WHERE a.x = a.y AND a.x = o.x AND a.y = o.x
                        GROUP BY a.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(spliceSql, "o", 1);

            // 5. WINDOW JOIN.
            final String windowJoinSql = """
                    SELECT o.id, l.aid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT a.id aid, count(c.id) n
                        FROM a
                        JOIN b ON b.x = a.x
                        WINDOW JOIN c ON c.x = a.x RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING
                        WHERE a.x = o.x AND b.x = o.x
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(windowJoinSql, "o", 1);
            assertQuery(windowJoinSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 6. Sub-query in FROM.
            final String subquerySql = """
                    SELECT o.id, l.sid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT s.id sid, count(*) n
                        FROM (SELECT id, x FROM a) s
                        JOIN b ON b.x = s.x
                        WHERE s.x = o.x AND b.x = o.x
                        GROUP BY s.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(subquerySql, "o", 1);
            assertQuery(subquerySql)
                    .noLeakCheck()
                    .returns("""
                            id\tsid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 7. Unqualified column, and conjuncts that are not column equalities.
            final String unqualifiedAndNonColSql = """
                    SELECT o.id, l.aid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT a.id aid, count(*) n
                        FROM a
                        WHERE x = a.y
                          AND a.flag
                          AND a.x = a.X
                          AND a.x = 1
                          AND 1 = a.x
                          AND a.x = a.y + 0
                          AND a.id > 0
                          AND a.x = o.x
                          AND a.y = o.x
                        GROUP BY a.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(unqualifiedAndNonColSql, "o", 1);
            assertQuery(unqualifiedAndNonColSql)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            """);

            // 8. Nested LATERAL whose WHERE clause equates its column with a column of the outermost query.
            final String nestedLateralSql = """
                    SELECT o.id, l1.aid, l1.n
                    FROM o
                    JOIN LATERAL (
                        SELECT l2.aid, l2.n
                        FROM o2
                        JOIN LATERAL (
                            SELECT a.id aid, count(*) n
                            FROM a
                            WHERE a.x = o.x AND a.y = o.x AND a.x = o2.x AND a.y = o2.x
                            GROUP BY a.id
                        ) l2
                        WHERE o2.x = o.x
                    ) l1
                    ORDER BY 1, 2
                    """;
            assertQuery(nestedLateralSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);
        });
    }

    @Test
    public void testLongChains() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, NULL), (3, 9)");

            createWideTable("t_lazy", 20);
            execute("INSERT INTO t_lazy VALUES (10, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 99)");
            final StringBuilder lazySql = new StringBuilder(
                    "SELECT o.id, l.tid, l.n FROM o JOIN LATERAL (SELECT t.id tid, count(*) n FROM t_lazy t WHERE "
            );
            for (int i = 0; i < 20; i++) {
                if (i > 0) {
                    lazySql.append(" AND ");
                }
                lazySql.append("t.c").append(i).append(" = t.c").append(i + 1);
            }
            lazySql.append(" AND t.c0 = o.k GROUP BY t.id) l ORDER BY 1, 2");
            assertQuery(lazySql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            """);

            for (int e : new int[]{50, 100, 200, 400}) {
                final String tbl = "t_" + e;
                createWideTable(tbl, e);
                assertQuery(buildSingleTableChainSql(tbl, e, e, true, true, true))
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("id\ttid\tn\n");
                assertQuery(buildWorstEndpointSql(tbl, e, e, true))
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("id\ttid\tn\n");
            }
        });
    }

    @Test
    public void testResidualConjunctCompactionPreservesOrderAndPredicates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, lo INT, hi INT)");
            execute("CREATE TABLE t (id INT, c0 INT, c1 INT, c2 INT, v INT)");
            execute("""
                    INSERT INTO o VALUES
                    (1, 10, 5, 15),
                    (2, 10, 12, 20),
                    (3, 20, 0, 100)
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (100, 10, 10, 10, 3),
                    (101, 10, 10, 10, 10),
                    (102, 10, 10, 10, 14),
                    (103, 10, 10, 10, 25),
                    (104, 20, 20, 20, 50)
                    """);

            // Redundant equalities around comparisons with the same outer column: both comparisons stay.
            final String nonGroupBySql = """
                    SELECT o.id, l.tid
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid
                        FROM t
                        WHERE t.c1 = t.c2 AND t.c0 = t.c1
                          AND t.c0 = o.k
                          AND t.v > o.k
                          AND t.c1 = o.k
                          AND t.v < o.k + 10
                          AND t.c2 = o.k
                    ) l
                    ORDER BY 1, 2
                    """;
            final String refSql = """
                    SELECT o.id, t.id tid
                    FROM o
                    JOIN t ON t.c0 = o.k AND t.c1 = o.k AND t.c2 = o.k AND t.v > o.k AND t.v < o.k + 10
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(nonGroupBySql, "o", 1);
            assertSqlCursors(refSql, nonGroupBySql);
            assertQuery(nonGroupBySql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid
                            1\t102
                            2\t102
                            """);

            // The same shape with GROUP BY: the comparisons filter before the grouping.
            final String groupBySql = """
                    SELECT o.id, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT count(*) n
                        FROM t
                        WHERE t.c1 = t.c2 AND t.c0 = t.c1
                          AND t.c0 = o.k
                          AND t.v > o.k
                          AND t.c1 = o.k
                          AND t.v < o.k + 10
                          AND t.c2 = o.k
                        GROUP BY t.c0
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(groupBySql, "o", 1);
            assertQuery(groupBySql)
                    .noLeakCheck()
                    .returns("""
                            id\tn
                            1\t1
                            2\t1
                            """);
        });
    }

    @Test
    public void testSeparateChainsAndCycles() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("CREATE TABLE t (id INT, c0 INT, c1 INT, c2 INT, c3 INT, c4 INT, c5 INT, d0 INT, d1 INT, u INT)");
            execute("INSERT INTO o VALUES (1, 5), (2, NULL)");
            execute("INSERT INTO t VALUES (10, 5, 5, 5, 5, 5, 5, 5, 5, 5), (11, 5, 5, 5, 5, 5, 5, 9, 9, 9), (12, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");

            // A cycle of equalities, spelled in mixed case.
            final String connectedCycleSql = """
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t
                        WHERE t.c0 = t.c1
                          AND t.c2 = t.c3 AND t.c3 = t.c4 AND t.c4 = t.c5
                          AND t.c0 = t.C2
                          AND t.c5 = t.C0
                          AND t.C1 = o.k AND t.c5 = o.k
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(connectedCycleSql, "o", 1);
            assertQuery(connectedCycleSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            1\t11\t1
                            2\t12\t1
                            """);

            // Two separate chains, each with a key of its own.
            final String disjointRootsSql = """
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t
                        WHERE t.c0 = t.c1 AND t.d0 = t.d1
                          AND t.c0 = o.k AND t.d0 = o.k
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(disjointRootsSql, "o", 1);
            assertQuery(disjointRootsSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);

            // A key column outside the chain, before the chain's key.
            final String missingFirstSql = """
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t
                        WHERE t.c0 = t.c1
                          AND t.u = o.k AND t.c0 = o.k
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(missingFirstSql, "o", 1);
            assertQuery(missingFirstSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);

            // A key column outside the chain, after the chain's key.
            final String missingSecondSql = """
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t
                        WHERE t.c0 = t.c1
                          AND t.c0 = o.k AND t.u = o.k
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(missingSecondSql, "o", 1);
            assertQuery(missingSecondSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);

            // Self-equalities only.
            final String selfOnlySql = """
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t
                        WHERE t.c0 = t.c0 AND t.c1 = t.C1
                          AND t.c0 = o.k AND t.c1 = o.k AND t.u = o.k
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """;
            assertOuterTableScanCount(selfOnlySql, "o", 1);
            assertQuery(selfOnlySql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);
        });
    }

    @Test
    public void testSingleLateralKeyAfterWideChainAndUnknownNames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1)");
            createWideTable("t_wide", 400);
            execute("CREATE TABLE t_small (id INT, c0 INT, c1 INT, c2 INT)");
            execute("INSERT INTO t_small VALUES (10, 1, 1, 1)");

            assertQuery(buildSingleTableChainSql("t_wide", 400, 400, true, true, true))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\ttid\tn\n");

            final String unknownTableSql = """
                    SELECT o.id, l.tid
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t_small t
                        WHERE ghost.c0 = t.c0 AND t.c0 = o.k AND t.c1 = o.k
                        GROUP BY t.id
                    ) l
                    """;
            assertExceptionNoLeakCheck(unknownTableSql, unknownTableSql.indexOf("ghost.c0"), "Invalid table name or alias");
            final String unknownColumnSql = """
                    SELECT o.id, l.tid
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t_small t
                        WHERE t.no_such_col = t.c0 AND t.c0 = o.k AND t.c1 = o.k
                        GROUP BY t.id
                    ) l
                    """;
            assertExceptionNoLeakCheck(unknownColumnSql, unknownColumnSql.indexOf("t.no_such_col"), "Invalid column");

            assertQuery("""
                    SELECT o.id, l.tid, l.n
                    FROM o
                    JOIN LATERAL (
                        SELECT t.id tid, count(*) n
                        FROM t_small t
                        WHERE t.c1 = t.c2 AND t.c0 = t.c1 AND t.c0 = o.k AND t.c2 = o.k
                        GROUP BY t.id
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            """);
        });
    }

    @Test
    public void testSqlContextsBindVariablesAndWalMode() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t (id INT, c0 INT, c1 INT, c2 INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO o VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 20, '2024-01-01T00:01:00.000000Z'),
                    (3, 30, '2024-01-01T00:02:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (100, 10, 10, 10, 5, '2024-01-01T00:00:00.000000Z'),
                    (101, 10, 10, 10, 15, '2024-01-01T00:00:10.000000Z'),
                    (102, 20, 20, 20, 25, '2024-01-01T00:01:00.000000Z')
                    """);
            drainWalQueue();

            // CTE + LEFT JOIN LATERAL + bind variable + ORDER BY + LIMIT
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            final String cteLeftSql = """
                    WITH base AS (SELECT id, k FROM o)
                    SELECT base.id, l.n
                    FROM base
                    LEFT JOIN LATERAL (
                        SELECT count(*) n
                        FROM t
                        WHERE t.c1 = t.c2 AND t.c0 = t.c1
                          AND t.v >= $1
                          AND t.c0 = base.k AND t.c2 = base.k
                        GROUP BY t.c0
                    ) l
                    ORDER BY base.id
                    LIMIT 2
                    """;
            assertQuery(cteLeftSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tn
                            1\t1
                            2\t1
                            """);

            // Re-execute with a new bind variable value
            bindVariableService.setInt(0, 0);
            assertQuery(cteLeftSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tn
                            1\t2
                            2\t1
                            """);

            // Subquery + UNION ALL context
            final String unionSql = """
                    SELECT * FROM (
                        SELECT o.id, l.n
                        FROM o
                        JOIN LATERAL (
                            SELECT count(*) n
                            FROM t
                            WHERE t.c1 = t.c2 AND t.c0 = t.c1 AND t.c0 = o.k AND t.c2 = o.k
                            GROUP BY t.c0
                        ) l
                        UNION ALL
                        SELECT o.id, l.n
                        FROM o
                        JOIN LATERAL (
                            SELECT count(*) n
                            FROM t
                            WHERE t.c0 = t.c1 AND t.c1 = t.c2 AND t.c2 = o.k AND t.c0 = o.k
                            GROUP BY t.c0
                        ) l
                    )
                    ORDER BY 1, 2
                    """;
            assertQuery(unionSql)
                    .noLeakCheck()
                    .returns("""
                            id\tn
                            1\t2
                            1\t2
                            2\t1
                            2\t1
                            """);
        });
    }

    @Test
    public void testWideChains() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, NULL), (3, 9)");
            createWideTable("t_50", 50);
            insertWideRow("t_50", 10, 50, 1, 1);
            insertWideRow("t_50", 11, 50, 1, 99);
            insertWideRow("t_50", 12, 50, null, null);
            final String conn50 = buildSingleTableChainSql("t_50", 50, 50, true, true, true) + " ORDER BY 1, 2";
            assertOuterTableScanCount(conn50, "o", 1);
            assertQuery(conn50)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            1\t11\t1
                            2\t12\t1
                            """);

            final String disconn50 = buildWorstEndpointSql("t_50", 50, 50, true) + " ORDER BY 1, 2";
            assertOuterTableScanCount(disconn50, "o", 1);
            assertQuery(disconn50)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);

            createWideTable("a_200", 200);
            createWideTable("b_200", 200);
            insertWideRow("a_200", 10, 200, 1, 1);
            insertWideRow("a_200", 11, 200, null, null);
            insertWideRow("a_200", 12, 200, 7, 7);
            insertWideRow("b_200", 20, 200, 1, 1);
            insertWideRow("b_200", 21, 200, null, null);
            final String twoTables = buildTwoTableJoinChainSql("a_200", "b_200", 200) + " ORDER BY 1, 2";
            assertOuterTableScanCount(twoTables, "o", 1);
            assertQuery(twoTables)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);
        });
    }

    private static String buildSingleTableChainSql(
            String tbl,
            int e,
            int r,
            boolean isReverseChain,
            boolean isConnected,
            boolean isGroupBy
    ) {
        final StringBuilder sb = new StringBuilder();
        sb.append("SELECT o.id, l.tid, l.n FROM o JOIN LATERAL (SELECT ");
        if (isGroupBy) {
            sb.append("t.id tid, count(*) n FROM ");
        } else {
            sb.append("t.id tid, t.c0 n FROM ");
        }
        sb.append(tbl).append(" t WHERE ");
        if (isReverseChain) {
            for (int i = e - 1; i >= 0; i--) {
                if (i < e - 1) {
                    sb.append(" AND ");
                }
                sb.append("t.c").append(i).append(" = t.c").append(i + 1);
            }
        } else {
            for (int i = 0; i < e; i++) {
                if (i > 0) {
                    sb.append(" AND ");
                }
                sb.append("t.c").append(i).append(" = t.c").append(i + 1);
            }
        }
        for (int i = 0; i < r; i++) {
            sb.append(" AND t.c").append(i % e).append(" = o.k");
        }
        if (isConnected) {
            sb.append(" AND t.c").append(e).append(" = o.k");
        } else {
            sb.append(" AND t.u = o.k");
        }
        if (isGroupBy) {
            sb.append(" GROUP BY t.id");
        }
        sb.append(") l");
        return sb.toString();
    }

    private static String buildTwoTableJoinChainSql(String tblA, String tblB, int half) {
        final StringBuilder sb = new StringBuilder();
        sb.append("SELECT o.id, l.aid, l.n FROM o JOIN LATERAL (SELECT a.id aid, count(*) n FROM ")
                .append(tblA).append(" a JOIN ").append(tblB).append(" b ON ");
        boolean isFirst = true;
        for (int i = half - 1; i >= 0; i--) {
            if (!isFirst) {
                sb.append(" AND ");
            }
            isFirst = false;
            sb.append("b.c").append(i).append(" = a.c").append(i + 1);
            sb.append(" AND a.c").append(i).append(" = b.c").append(i);
        }
        sb.append(" WHERE ");
        isFirst = true;
        for (int i = 0; i < half; i++) {
            if (!isFirst) {
                sb.append(" AND ");
            }
            isFirst = false;
            sb.append("a.c").append(i).append(" = o.k AND b.c").append(i).append(" = o.k");
        }
        sb.append(" AND a.c").append(half).append(" = o.k GROUP BY a.id) l");
        return sb.toString();
    }

    private static String buildWorstEndpointSql(String tbl, int e, int r, boolean isGroupBy) {
        final StringBuilder sb = new StringBuilder();
        sb.append("SELECT o.id, l.tid, l.n FROM o JOIN LATERAL (SELECT ");
        if (isGroupBy) {
            sb.append("t.id tid, count(*) n FROM ");
        } else {
            sb.append("t.id tid, t.c0 n FROM ");
        }
        sb.append(tbl).append(" t WHERE ");
        for (int i = 0; i < e; i++) {
            if (i > 0) {
                sb.append(" AND ");
            }
            sb.append("t.c").append(i).append(" = t.c").append(i + 1);
        }
        for (int i = 0; i < r; i++) {
            sb.append(" AND t.c").append(e).append(" = o.k");
        }
        sb.append(" AND t.u = o.k");
        if (isGroupBy) {
            sb.append(" GROUP BY t.id");
        }
        sb.append(") l");
        return sb.toString();
    }

    private static int countOccurrences(String text, String sub) {
        int count = 0;
        int idx = 0;
        while ((idx = text.indexOf(sub, idx)) != -1) {
            count++;
            idx += sub.length();
        }
        return count;
    }

    private void assertOuterTableScanCount(String sql, String tableName, int expectedScans) throws Exception {
        final String plan = getPlanSink(sql).getSink().toString();
        final String scanMarker = isBatchEngine() ? "Table Scan table: " + tableName : "Frame forward scan on: " + tableName;
        final int scans = countOccurrences(plan, scanMarker);
        Assert.assertEquals("Unexpected scan count for " + tableName + " in plan:\n" + plan, expectedScans, scans);
    }

    private void createWideTable(String tbl, int n) throws Exception {
        final StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(tbl).append(" (id INT");
        for (int i = 0; i <= n; i++) {
            ddl.append(", c").append(i).append(" INT");
        }
        ddl.append(", u INT)");
        execute(ddl.toString());
    }

    private void insertWideRow(String tbl, int id, int n, Integer chainVal, Integer uVal) throws Exception {
        final StringBuilder sql = new StringBuilder("INSERT INTO ").append(tbl).append(" VALUES (").append(id);
        for (int i = 0; i <= n; i++) {
            sql.append(", ").append(chainVal == null ? "NULL" : chainVal);
        }
        sql.append(", ").append(uVal == null ? "NULL" : uVal).append(')');
        execute(sql.toString());
    }
}
