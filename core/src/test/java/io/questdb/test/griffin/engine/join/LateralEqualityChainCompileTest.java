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

import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that {@code LateralJoinRewriter} builds layer column-equality equivalence classes
 * lazily once per data-source layer in O(E) time and resolves residual outer-ref conjuncts in
 * O(R) time with zero retained scratch references and bounded pooled-compiler capacity.
 */
public class LateralEqualityChainCompileTest extends AbstractCairoTest {
    private static final int INITIAL_EQUATED_CAPACITY = 16 * 2 + 16;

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

            // Same-type equality chains eliminate the outer-ref join for every supported column type.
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

            // Mixed-type bridge (INT = LONG = INT) breaks transitivity so the outer-ref join stays.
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
            assertOuterTableScanCount(mixedIntLongSql, "o", 2);
            assertQuery(mixedIntLongSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            2\t11\t1
                            """);

            // Mixed-type bridge (VARCHAR = STRING = VARCHAR) also breaks transitivity.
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
            assertOuterTableScanCount(mixedVarcharStringSql, "o", 2);
            assertQuery(mixedVarcharStringSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            2\t11\t1
                            3\t12\t1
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

            // 1. CROSS JOIN with WHERE equality equates a.x and b.x (eliminates outer-ref join).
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

            // 2. Unaliased INNER JOIN (alias == null) + aliased INNER JOIN (alias != null) + NULL WHERE clause.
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

            // 3. LEFT JOIN column cannot participate in transitivity (joinType != INNER/CROSS).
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
            assertOuterTableScanCount(leftSql, "o", 2);
            assertQuery(leftSql)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 4. Layer with INNER join + non-INNER supported joins (ASOF, LT, RIGHT, FULL, SPLICE, UNNEST):
            //    INNER equality still equates a.x and b.x.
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

            // SPLICE JOIN requires a direct timestamped table on the left; base-table equality still eliminates outer-ref join.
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

            // 5. Unsupported join type in layer (WINDOW JOIN hits default: return false in buildLayerEqualityClasses).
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
            assertOuterTableScanCount(windowJoinSql, "o", 2);
            assertQuery(windowJoinSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 6. Subquery in FROM hits table.getTableNameExpr() == null (returns -1, keeps outer-ref join).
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
            assertOuterTableScanCount(subquerySql, "o", 2);
            assertQuery(subquerySql)
                    .noLeakCheck()
                    .returns("""
                            id\tsid\tn
                            1\t10\t1
                            2\t11\t1
                            """);

            // 7. Unqualified column in WHERE equality (dot < 1) does not equate columns,
            //    while non-column equalities (constants on either side, expressions, inequalities,
            //    self-equality, boolean column named "and") are ignored.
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
            assertOuterTableScanCount(unqualifiedAndNonColSql, "o", 2);
            assertQuery(unqualifiedAndNonColSql)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tn
                            1\t10\t1
                            """);

            // 8. Nested LATERAL where inner WHERE equates an inner column with an enclosing outer column
            //    (hits node.lateralDepth != 0 in getInnerTableColumnType()).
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

            // Redundant equalities interleaved before, between, and after non-equality residual conjuncts
            // on the same equated outer column o.k (so isAllEqualities is true and collectResidualConjuncts()
            // runs forward compaction with writeIdx != i): must retain both t.v > o.k and t.v < o.k + 10
            // while removing t.c0 = o.k and t.c1 = o.k.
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

            // Same interleaved shape with GROUP BY: residual non-equality conjuncts keep the outer-ref join
            // and filter before GROUP BY.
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
            assertOuterTableScanCount(groupBySql, "o", 2);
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
        final int scans = countOccurrences(plan, "Frame forward scan on: " + tableName);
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


    @Test
    public void testDeepAndChainIterativeWalk() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 7), (2, NULL)");
            createWideTable("t_deep", 16);
            execute("INSERT INTO t_deep VALUES (10, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 99)");
            execute("INSERT INTO t_deep VALUES (11, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 99)");

            // Build a 1,500-conjunct left-leaning AND chain to verify iterative traversal (no StackOverflowError)
            // and union-find duplicate-edge handling (ra == rb).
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

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
// [pr7674-only]                 final long scansBefore = compiler.getLateralEquatedColumnScansForTesting();
                Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                 Assert.assertEquals(totalEqualities, compiler.getLateralEquatedColumnScansForTesting() - scansBefore);
// [pr7674-only]                 Assert.assertEquals(INITIAL_EQUATED_CAPACITY, compiler.getLateralEquatedColumnCapacityForTesting());
                compiler.clear();
// [pr7674-only]                 Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }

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
    public void testLinearScanScalingAndLazyBuild() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, NULL), (3, 9)");

            // 1. Single correlated equality: mapped already equals equivalent.token, so the
            //    equality union-find is never built (0 scans).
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
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
// [pr7674-only]                 final long before = compiler.getLateralEquatedColumnScansForTesting();
                Misc.free(compiler.compile(lazySql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                 Assert.assertEquals(0, compiler.getLateralEquatedColumnScansForTesting() - before);
            }
            assertQuery(lazySql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            """);

            // 2. Scaling E = R in {50, 100, 200, 400}: both reverse-ordered connected chains and
            //    disconnected worst-endpoint chains must scan exactly E equalities (O(E), not O(R * E^2)).
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int e : new int[]{50, 100, 200, 400}) {
                    final String tbl = "t_" + e;
                    createWideTable(tbl, e);

                    final String connRevSql = buildSingleTableChainSql(tbl, e, e, true, true, true);
// [pr7674-only]                     final long beforeConn = compiler.getLateralEquatedColumnScansForTesting();
                    Misc.free(compiler.compile(connRevSql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                     Assert.assertEquals("connected reverse chain scans at E=" + e, e, compiler.getLateralEquatedColumnScansForTesting() - beforeConn);

                    final String worstDisconnSql = buildWorstEndpointSql(tbl, e, e, true);
// [pr7674-only]                     final long beforeWorst = compiler.getLateralEquatedColumnScansForTesting();
                    Misc.free(compiler.compile(worstDisconnSql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                     Assert.assertEquals("disconnected worst-endpoint scans at E=" + e, e, compiler.getLateralEquatedColumnScansForTesting() - beforeWorst);
                }

                // 3. Two-table INNER JOIN ON reverse chain (E=400, R=400, GROUP BY) scans exactly 400 equalities
                //    and eliminates the outer-ref join.
                createWideTable("a_200", 200);
                createWideTable("b_200", 200);
                final String twoTableSql = buildTwoTableJoinChainSql("a_200", "b_200", 200);
// [pr7674-only]                 final long beforeTwo = compiler.getLateralEquatedColumnScansForTesting();
                Misc.free(compiler.compile(twoTableSql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                 Assert.assertEquals(400, compiler.getLateralEquatedColumnScansForTesting() - beforeTwo);
                assertOuterTableScanCount(twoTableSql, "o", 1);
            }

            // 4. Verify connected chain eliminates outer-ref join while disconnected chain keeps it,
            //    and both return exact rows matching independent SQL.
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
            assertOuterTableScanCount(disconn50, "o", 2);
            assertQuery(disconn50)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);
        });
    }


    @Test
    public void testScratchCapacityShrinkAndErrorPathCleanup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1)");
            createWideTable("t_wide", 400);
            execute("CREATE TABLE t_small (id INT, c0 INT, c1 INT, c2 INT)");
            execute("INSERT INTO t_small VALUES (10, 1, 1, 1)");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
// [pr7674-only]                 Assert.assertEquals(INITIAL_EQUATED_CAPACITY, compiler.getLateralEquatedColumnCapacityForTesting());
// [pr7674-only]                 Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // 1. Wide E=400 query grows equatedColumnIds and equatedColumnParents past initial capacity;
                //    clearEquatedColumns() must shrink both back immediately and hold 0 references.
                final String wideSql = buildSingleTableChainSql("t_wide", 400, 400, true, true, true);
                Misc.free(compiler.compile(wideSql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                 Assert.assertEquals(INITIAL_EQUATED_CAPACITY, compiler.getLateralEquatedColumnCapacityForTesting());
                compiler.clear();
// [pr7674-only]                 Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // 2. Small E=2 query on the same compiler reuses the shrunk buffers in place without reallocating.
                final String smallSql = """
                        SELECT o.id, l.tid, l.n
                        FROM o
                        JOIN LATERAL (
                            SELECT t.id tid, count(*) n
                            FROM t_small t
                            WHERE t.c1 = t.c2 AND t.c0 = t.c1 AND t.c0 = o.k AND t.c2 = o.k
                            GROUP BY t.id
                        ) l
                        """;
// [pr7674-only]                 final long scansBefore = compiler.getLateralEquatedColumnScansForTesting();
                Misc.free(compiler.compile(smallSql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                 Assert.assertEquals(2, compiler.getLateralEquatedColumnScansForTesting() - scansBefore);
// [pr7674-only]                 Assert.assertEquals(INITIAL_EQUATED_CAPACITY, compiler.getLateralEquatedColumnCapacityForTesting());
                compiler.clear();
// [pr7674-only]                 Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // 3. Error paths: unknown table prefix (index < 0) and unknown column (column == null)
                //    in getInnerTableColumnType() throw SqlException and leave 0 retained references.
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
                try {
                    Misc.free(compiler.compile(unknownTableSql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException for unknown table prefix");
                } catch (SqlException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("Invalid table name or alias"));
                }
                compiler.clear();
// [pr7674-only]                 Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
// [pr7674-only]                 Assert.assertEquals(INITIAL_EQUATED_CAPACITY, compiler.getLateralEquatedColumnCapacityForTesting());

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
                try {
                    Misc.free(compiler.compile(unknownColumnSql, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException for unknown column");
                } catch (SqlException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("Invalid column"));
                }
                compiler.clear();
// [pr7674-only]                 Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
// [pr7674-only]                 Assert.assertEquals(INITIAL_EQUATED_CAPACITY, compiler.getLateralEquatedColumnCapacityForTesting());

                // 4. Compiler remains healthy and produces exact results after errors.
                Misc.free(compiler.compile(smallSql, sqlExecutionContext).getRecordCursorFactory());
                compiler.clear();
// [pr7674-only]                 Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }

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
    public void testUnionFindSizeMergesPathSplittingCyclesAndCaseInsensitivity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("CREATE TABLE t (id INT, c0 INT, c1 INT, c2 INT, c3 INT, c4 INT, c5 INT, d0 INT, d1 INT, u INT)");
            execute("INSERT INTO o VALUES (1, 5), (2, NULL)");
            execute("INSERT INTO t VALUES (10, 5, 5, 5, 5, 5, 5, 5, 5, 5), (11, 5, 5, 5, 5, 5, 5, 9, 9, 9), (12, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");

            // Exercises:
            // - union-by-size in both directions (sizeA <= sizeB and sizeA > sizeB):
            //   {c0, c1} (size 2, c1 -> c0) merged with {c2, c3, c4, c5} (size 4, root c2) gives c1 -> c0 -> c2
            // - cycle edge c5 = c0 (ra == rb)
            // - path splitting (gp >= 0) when probing depth-2 leaf t.c1 <-> t.c5
            // - case-insensitive column tokens (t.C1, t.c5, t.C2)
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

            // Disjoint component: {c0, c1} and {d0, d1} are both in the union-find but have different roots (rootA != rootB).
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
            assertOuterTableScanCount(disjointRootsSql, "o", 2);
            assertQuery(disjointRootsSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);

            // Missing first operand (idA < 0: u not in any equality, mapped = c0 is in equality).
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
            assertOuterTableScanCount(missingFirstSql, "o", 2);
            assertQuery(missingFirstSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);

            // Missing second operand (idA >= 0: c0 is in equality, mapped = u is not in any equality).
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
            assertOuterTableScanCount(missingSecondSql, "o", 2);
            assertQuery(missingSecondSql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);

            // All equalities are self-equalities (skipped) -> buildLayerEqualityClasses() returns false (equalityState = -1),
            // and multiple mismatching conjuncts reuse equalityState = -1 without rescanning.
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
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
// [pr7674-only]                 final long before = compiler.getLateralEquatedColumnScansForTesting();
                Misc.free(compiler.compile(selfOnlySql, sqlExecutionContext).getRecordCursorFactory());
// [pr7674-only]                 Assert.assertEquals(0, compiler.getLateralEquatedColumnScansForTesting() - before);
            }
            assertOuterTableScanCount(selfOnlySql, "o", 2);
            assertQuery(selfOnlySql)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\tn
                            1\t10\t1
                            2\t12\t1
                            """);
        });
    }
}
