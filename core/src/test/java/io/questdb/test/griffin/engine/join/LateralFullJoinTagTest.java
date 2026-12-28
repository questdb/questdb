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
import org.junit.Test;

public class LateralFullJoinTagTest extends AbstractCairoTest {

    @Test
    public void testDuplicateOuterRefColumnNamesInScalarCountAndPerSidePaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT)");
            execute("INSERT INTO a VALUES (10, 1), (30, 2), (40, 3), (60, 4)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO b VALUES (20, 1), (30, 2), (50, 3), (70, 4)");
            execute("CREATE TABLE b_upper (ID INT, k INT)");
            execute("INSERT INTO b_upper VALUES (20, 1), (30, 2), (50, 3), (70, 4)");
            execute("CREATE TABLE b_diff (other_id INT, k INT)");
            execute("INSERT INTO b_diff VALUES (20, 1), (30, 2), (50, 3), (70, 4)");
            execute("CREATE TABLE c_id1 (id1 INT, k INT)");
            execute("INSERT INTO c_id1 VALUES (200, 1), (300, 2), (500, 3), (700, 4)");
            execute("CREATE TABLE c_diff (cid1 INT, k INT)");
            execute("INSERT INTO c_diff VALUES (200, 1), (300, 2), (500, 3), (700, 4)");
            execute("CREATE TABLE d_upper (ID INT, k INT)");
            execute("INSERT INTO d_upper VALUES (2000, 1), (3000, 2), (5000, 3), (7000, 4)");
            execute("CREATE TABLE d_diff (did INT, k INT)");
            execute("INSERT INTO d_diff VALUES (2000, 1), (3000, 2), (5000, 3), (7000, 4)");
            execute("CREATE TABLE r (cid INT, cv INT)");
            execute("INSERT INTO r VALUES (10, 100), (30, 300), (60, 600), (99, 999)");
            execute("CREATE TABLE t1 (m INT, x INT, y INT, v1 INT)");
            execute("INSERT INTO t1 VALUES (1, 10, 20, 101), (2, 30, 30, 102), (3, 40, 50, 103)");
            execute("CREATE TABLE t2 (m INT, x INT, y INT, v2 INT)");
            execute("INSERT INTO t2 VALUES (1, 10, 20, 201), (2, 30, 30, 202), (4, 40, 50, 204)");
            execute("CREATE TABLE t3 (m INT, v3 INT)");
            execute("INSERT INTO t3 VALUES (1, 301), (2, 302), (5, 305)");

            // Direct scalar count(*) lateral followed by outer RIGHT JOIN (exact & case-insensitive)
            final String expectedRight = """
                    aid\tbid\tcnt\tcv
                    10\t20\t1\t100
                    30\t30\t1\t300
                    60\t70\t0\t600
                    null\tnull\tnull\t999
                    """;
            assertQuery("""
                    SELECT a.id aid, b.id bid, lat.cnt, r.cv
                    FROM a JOIN b ON a.v = b.k
                    CROSS JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b.id) lat
                    RIGHT JOIN r ON a.id = r.cid
                    ORDER BY r.cid, aid, bid
                    """)
                    .returns(expectedRight);
            assertQuery("""
                    SELECT a.id aid, b_upper.ID bid, lat.cnt, r.cv
                    FROM a JOIN b_upper ON a.v = b_upper.k
                    CROSS JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b_upper.ID) lat
                    RIGHT JOIN r ON a.id = r.cid
                    ORDER BY r.cid, aid, bid
                    """)
                    .returns(expectedRight);

            // Direct scalar count(*) LEFT JOIN LATERAL followed by outer FULL JOIN
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.cnt, r.cv
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            LEFT JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b_diff.other_id) lat ON true
                            FULL JOIN r ON a.id = r.cid
                            ORDER BY r.cid, aid, bid""",
                    """
                            SELECT a.id aid, b.id bid, lat.cnt, r.cv
                            FROM a JOIN b ON a.v = b.k
                            LEFT JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b.id) lat ON true
                            FULL JOIN r ON a.id = r.cid
                            ORDER BY r.cid, aid, bid"""
            );

            // Self-compensated scalar branch inside lateral body before RIGHT JOIN
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v1, lat.cnt, lat.v3
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.cnt, t3.v3
                                FROM t1
                                LEFT JOIN (SELECT count(*) cnt FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id) s ON true
                                RIGHT JOIN t3 ON t1.m = t3.m
                            ) lat
                            ORDER BY 1, 2, 3, 4, 5""",
                    """
                            SELECT a.id aid, b.id bid, lat.v1, lat.cnt, lat.v3
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.cnt, t3.v3
                                FROM t1
                                LEFT JOIN (SELECT count(*) cnt FROM t2 WHERE t2.x = a.id AND t2.y = b.id) s ON true
                                RIGHT JOIN t3 ON t1.m = t3.m
                            ) lat
                            ORDER BY 1, 2, 3, 4, 5"""
            );

            // Combined isPerSidePush + isSelfCompensatedOuter (pushDownPerSidePush mutates outerToInnerAlias with COUNT_DRIVER_PREFIX)
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.cnt, r.cv
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            LEFT JOIN LATERAL (
                                SELECT count(*) cnt
                                FROM t1
                                JOIN (SELECT count(*) c2 FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id) s ON s.c2 > 0
                            ) lat ON true
                            RIGHT JOIN r ON a.id = r.cid
                            ORDER BY r.cid, aid, bid""",
                    """
                            SELECT a.id aid, b.id bid, lat.cnt, r.cv
                            FROM a JOIN b ON a.v = b.k
                            LEFT JOIN LATERAL (
                                SELECT count(*) cnt
                                FROM t1
                                JOIN (SELECT count(*) c2 FROM t2 WHERE t2.x = a.id AND t2.y = b.id) s ON s.c2 > 0
                            ) lat ON true
                            RIGHT JOIN r ON a.id = r.cid
                            ORDER BY r.cid, aid, bid"""
            );

            // pushDownPerSidePush with scalarCountDriver (no outer nulling join)
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v1, lat.c2
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            LEFT JOIN LATERAL (
                                SELECT t1.v1, s.c2
                                FROM t1
                                JOIN (SELECT count(*) c2 FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id) s ON true
                            ) lat ON true
                            ORDER BY 1, 2, 3, 4""",
                    """
                            SELECT a.id aid, b.id bid, lat.v1, lat.c2
                            FROM a JOIN b ON a.v = b.k
                            LEFT JOIN LATERAL (
                                SELECT t1.v1, s.c2
                                FROM t1
                                JOIN (SELECT count(*) c2 FROM t2 WHERE t2.x = a.id AND t2.y = b.id) s ON true
                            ) lat ON true
                            ORDER BY 1, 2, 3, 4"""
            );

            // 4-way collision including pre-existing id1 and uppercase ID
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, c_diff.cid1 c1, d_diff.did did, lat.cnt, r.cv
                            FROM a JOIN b_diff ON a.v = b_diff.k JOIN c_diff ON a.v = c_diff.k JOIN d_diff ON a.v = d_diff.k
                            CROSS JOIN LATERAL (
                                SELECT count(*) cnt FROM t1
                                WHERE t1.x = a.id AND t1.y = b_diff.other_id AND c_diff.cid1 > 0 AND d_diff.did > 0
                            ) lat
                            RIGHT JOIN r ON a.id = r.cid
                            ORDER BY r.cid, 1, 2, 3, 4""",
                    """
                            SELECT a.id aid, b.id bid, c_id1.id1 c1, d_upper.ID did, lat.cnt, r.cv
                            FROM a JOIN b ON a.v = b.k JOIN c_id1 ON a.v = c_id1.k JOIN d_upper ON a.v = d_upper.k
                            CROSS JOIN LATERAL (
                                SELECT count(*) cnt FROM t1
                                WHERE t1.x = a.id AND t1.y = b.id AND c_id1.id1 > 0 AND d_upper.ID > 0
                            ) lat
                            RIGHT JOIN r ON a.id = r.cid
                            ORDER BY r.cid, 1, 2, 3, 4"""
            );

            // Sibling LATERAL joins: colliding, non-colliding, then case-insensitive colliding
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, l1.cnt c1, l2.cnt c2, l3.cnt c3, r.cv
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b_diff.other_id) l1
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = a.id AND t2.m = a.v) l2
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b_diff.other_id) l3
                            RIGHT JOIN r ON a.id = r.cid
                            ORDER BY r.cid, aid, bid""",
                    """
                            SELECT a.id aid, b.id bid, l1.cnt c1, l2.cnt c2, l3.cnt c3, r.cv
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b.id) l1
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = a.id AND t2.m = a.v) l2
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b.ID) l3
                            RIGHT JOIN r ON a.id = r.cid
                            ORDER BY r.cid, aid, bid"""
            );

            // 2-level nested LATERAL hitting isOuterRefCopyWrapper with duplicate outer column names
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.cnt
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT lat2.cnt FROM t1
                                CROSS JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.m = t1.m AND t2.x = a.id AND t2.y = b_diff.other_id) lat2
                                RIGHT JOIN t3 ON t1.m = t3.m
                            ) lat
                            ORDER BY 1, 2, 3""",
                    """
                            SELECT a.id aid, b.id bid, lat.cnt
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT lat2.cnt FROM t1
                                CROSS JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.m = t1.m AND t2.x = a.id AND t2.y = b.id) lat2
                                RIGHT JOIN t3 ON t1.m = t3.m
                            ) lat
                            ORDER BY 1, 2, 3"""
            );
        });
    }

    @Test
    public void testDuplicateOuterRefColumnNamesInTaggedAndCopyPaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT)");
            execute("INSERT INTO a VALUES (10, 1), (30, 2), (40, 3)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO b VALUES (20, 1), (30, 2), (50, 3)");
            execute("CREATE TABLE b_upper (ID INT, k INT)");
            execute("INSERT INTO b_upper VALUES (20, 1), (30, 2), (50, 3)");
            execute("CREATE TABLE b_diff (other_id INT, k INT)");
            execute("INSERT INTO b_diff VALUES (20, 1), (30, 2), (50, 3)");
            execute("CREATE TABLE c_id1 (id1 INT, k INT)");
            execute("INSERT INTO c_id1 VALUES (200, 1), (300, 2), (500, 3)");
            execute("CREATE TABLE c_diff (cid1 INT, k INT)");
            execute("INSERT INTO c_diff VALUES (200, 1), (300, 2), (500, 3)");
            execute("CREATE TABLE d_upper (ID INT, k INT)");
            execute("INSERT INTO d_upper VALUES (2000, 1), (3000, 2), (5000, 3)");
            execute("CREATE TABLE d_diff (did INT, k INT)");
            execute("INSERT INTO d_diff VALUES (2000, 1), (3000, 2), (5000, 3)");
            execute("CREATE TABLE t1 (m INT, x INT, y INT, v1 INT)");
            execute("INSERT INTO t1 VALUES (1, 10, 20, 101), (2, 30, 30, 102), (3, 40, 50, 103)");
            execute("CREATE TABLE t2 (m INT, x INT, y INT, v2 INT)");
            execute("INSERT INTO t2 VALUES (1, 10, 20, 201), (2, 30, 30, 202), (4, 40, 50, 204)");
            execute("CREATE TABLE t3 (m INT, v3 INT)");
            execute("INSERT INTO t3 VALUES (1, 301), (2, 302), (5, 305)");
            execute("CREATE TABLE ia (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ia VALUES (10, 10, 1::timestamp), (11, 30, 2::timestamp), (12, 40, 3::timestamp)");
            execute("CREATE TABLE ic (id INT, sid INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ic VALUES (100, 21, 1::timestamp), (101, 22, 2::timestamp), (102, 23, 3::timestamp)");
            execute("CREATE TABLE ib (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ib VALUES (20, 5, 1::timestamp), (21, 1, 2::timestamp), (24, 3, 3::timestamp)");

            // addCopyColumns via wrapWithOuterRefCopy: RIGHT JOIN and FULL JOIN in body (exact & case-insensitive)
            final String rightControl = """
                    SELECT a.id aid, b_diff.other_id bid, lat.bid2, lat.v1, lat.v2
                    FROM a JOIN b_diff ON a.v = b_diff.k
                    CROSS JOIN LATERAL (SELECT b_diff.other_id bid2, t1.v1, t2.v2 FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id) lat
                    ORDER BY 1, 2, 3, 4, 5""";
            assertSqlCursors(
                    rightControl,
                    """
                            SELECT a.id aid, b.id bid, lat.bid2, lat.v1, lat.v2
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (SELECT b.id bid2, t1.v1, t2.v2 FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id) lat
                            ORDER BY 1, 2, 3, 4, 5"""
            );
            assertSqlCursors(
                    rightControl,
                    """
                            SELECT a.id aid, b_upper.ID bid, lat.bid2, lat.v1, lat.v2
                            FROM a JOIN b_upper ON a.v = b_upper.k
                            CROSS JOIN LATERAL (SELECT b_upper.ID bid2, t1.v1, t2.v2 FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id) lat
                            ORDER BY 1, 2, 3, 4, 5"""
            );
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.bid2, lat.v1, lat.v2
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            LEFT JOIN LATERAL (SELECT b_diff.other_id bid2, t1.v1, t2.v2 FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id) lat ON true
                            ORDER BY 1, 2, 3, 4, 5""",
                    """
                            SELECT a.id aid, b.id bid, lat.bid2, lat.v1, lat.v2
                            FROM a JOIN b ON a.v = b.k
                            LEFT JOIN LATERAL (SELECT b.id bid2, t1.v1, t2.v2 FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id) lat ON true
                            ORDER BY 1, 2, 3, 4, 5"""
            );
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.bid2, lat.v1, lat.v2
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (SELECT b_diff.other_id bid2, t1.v1, t2.v2 FROM t1 FULL JOIN t2 ON t1.m = t2.m AND t1.x = a.id) lat
                            ORDER BY 1, 2, 3, 4, 5""",
                    """
                            SELECT a.id aid, b.id bid, lat.bid2, lat.v1, lat.v2
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (SELECT b.id bid2, t1.v1, t2.v2 FROM t1 FULL JOIN t2 ON t1.m = t2.m AND t1.x = a.id) lat
                            ORDER BY 1, 2, 3, 4, 5"""
            );

            // addBranchTagMarker: correlated FROM and INNER subqueries followed by FULL JOIN
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v1, lat.v2
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT s.v1, t2.v2
                                FROM (SELECT t1.m, t1.v1 FROM t1 WHERE t1.x = a.id AND t1.y = b_diff.other_id) s
                                FULL JOIN t2 ON s.m = t2.m
                            ) lat
                            ORDER BY 1, 2, 3, 4""",
                    """
                            SELECT a.id aid, b.id bid, lat.v1, lat.v2
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT s.v1, t2.v2
                                FROM (SELECT t1.m, t1.v1 FROM t1 WHERE t1.x = a.id AND t1.y = b.id) s
                                FULL JOIN t2 ON s.m = t2.m
                            ) lat
                            ORDER BY 1, 2, 3, 4"""
            );
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v1, lat.v2, lat.v3
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2, t3.v3
                                FROM t1
                                INNER JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id) s ON t1.m = s.m
                                FULL JOIN t3 ON s.m = t3.m
                            ) lat
                            ORDER BY 1, 2, 3, 4, 5""",
                    """
                            SELECT a.id aid, b.id bid, lat.v1, lat.v2, lat.v3
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2, t3.v3
                                FROM t1
                                INNER JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b.id) s ON t1.m = s.m
                                FULL JOIN t3 ON s.m = t3.m
                            ) lat
                            ORDER BY 1, 2, 3, 4, 5"""
            );

            // collectCopyTag + cloneOuterRef silent-drop paths: FULL / RIGHT / INNER correlated subqueries & ASOF JOIN
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v1, lat.v2
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2
                                FROM t1
                                FULL JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id) s ON t1.m = s.m
                            ) lat
                            ORDER BY 1, 2, 3, 4""",
                    """
                            SELECT a.id aid, b.id bid, lat.v1, lat.v2
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2
                                FROM t1
                                FULL JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b.id) s ON t1.m = s.m
                            ) lat
                            ORDER BY 1, 2, 3, 4"""
            );
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v1, lat.v2
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2
                                FROM t1
                                RIGHT JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id) s ON t1.m = s.m
                            ) lat
                            ORDER BY 1, 2, 3, 4""",
                    """
                            SELECT a.id aid, b.id bid, lat.v1, lat.v2
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2
                                FROM t1
                                RIGHT JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b.id) s ON t1.m = s.m
                            ) lat
                            ORDER BY 1, 2, 3, 4"""
            );
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v1, lat.v2
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2
                                FROM t1
                                INNER JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id) s ON t1.m = s.m
                            ) lat
                            ORDER BY 1, 2, 3, 4""",
                    """
                            SELECT a.id aid, b.id bid, lat.v1, lat.v2
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1, s.v2
                                FROM t1
                                INNER JOIN (SELECT t2.m, t2.v2 FROM t2 WHERE t2.x = a.id AND t2.y = b.id) s ON t1.m = s.m
                            ) lat
                            ORDER BY 1, 2, 3, 4"""
            );
            assertQuery("""
                    SELECT a.id aid, b.id bid, l.bid2, l.aid2, l.sid
                    FROM a JOIN b ON a.v = b.k
                    CROSS JOIN LATERAL (
                        SELECT b.id bid2, ia.id aid2, ib.id sid
                        FROM ia JOIN ic ON ic.sid = ia.id + 11 AND a.id > 0
                        ASOF JOIN ib
                        WHERE ia.x = a.id
                    ) l
                    ORDER BY 1, 2, 3, 4, 5
                    """)
                    .expectSize()
                    .returns("""
                            aid\tbid\tbid2\taid2\tsid
                            10\t20\t20\t10\t20
                            30\t30\t30\t11\t21
                            40\t50\t50\t12\t24
                            """);

            // 4-way collision where id1 precedes the second id (id, id1, id, ID)
            assertSqlCursors(
                    """
                            SELECT a.id aid, c_diff.cid1 c1, b_diff.other_id bid, d_diff.did did, lat.v1, lat.v2, lat.s
                            FROM a JOIN c_diff ON a.v = c_diff.k JOIN b_diff ON a.v = b_diff.k JOIN d_diff ON a.v = d_diff.k
                            CROSS JOIN LATERAL (
                                SELECT c_diff.cid1 + b_diff.other_id + d_diff.did s, t1.v1, t2.v2
                                FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id
                            ) lat
                            ORDER BY 1, 2, 3, 4, 5, 6, 7""",
                    """
                            SELECT a.id aid, c_id1.id1 c1, b.id bid, d_upper.ID did, lat.v1, lat.v2, lat.s
                            FROM a JOIN c_id1 ON a.v = c_id1.k JOIN b ON a.v = b.k JOIN d_upper ON a.v = d_upper.k
                            CROSS JOIN LATERAL (
                                SELECT c_id1.id1 + b.id + d_upper.ID s, t1.v1, t2.v2
                                FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id
                            ) lat
                            ORDER BY 1, 2, 3, 4, 5, 6, 7"""
            );

            // Set operations (compensateSetOp) with duplicate outer column names
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.v
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1 v FROM t1 WHERE t1.x = a.id AND t1.y = b_diff.other_id
                                UNION ALL
                                SELECT t2.v2 v FROM t2 WHERE t2.x = a.id AND t2.y = b_diff.other_id
                            ) lat
                            ORDER BY 1, 2, 3""",
                    """
                            SELECT a.id aid, b.id bid, lat.v
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (
                                SELECT t1.v1 v FROM t1 WHERE t1.x = a.id AND t1.y = b.id
                                UNION ALL
                                SELECT t2.v2 v FROM t2 WHERE t2.x = a.id AND t2.y = b.id
                            ) lat
                            ORDER BY 1, 2, 3"""
            );

            // Pathological user column starting with __qdb_outer_ref__ on both outer tables
            execute("CREATE TABLE p1 (\"__qdb_outer_ref__9_id\" INT, v INT)");
            execute("INSERT INTO p1 VALUES (10, 1), (30, 2), (40, 3)");
            execute("CREATE TABLE p2 (\"__qdb_outer_ref__9_id\" INT, k INT)");
            execute("INSERT INTO p2 VALUES (20, 1), (30, 2), (50, 3)");
            assertSqlCursors(
                    rightControl,
                    """
                            SELECT p1."__qdb_outer_ref__9_id" aid, p2."__qdb_outer_ref__9_id" bid, lat.bid2, lat.v1, lat.v2
                            FROM p1 JOIN p2 ON p1.v = p2.k
                            CROSS JOIN LATERAL (
                                SELECT p2."__qdb_outer_ref__9_id" bid2, t1.v1, t2.v2
                                FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = p1."__qdb_outer_ref__9_id"
                            ) lat
                            ORDER BY 1, 2, 3, 4, 5"""
            );

            // Pass 3 expression lifting with duplicate outer column names
            assertSqlCursors(
                    """
                            SELECT a.id aid, b_diff.other_id bid, lat.s, lat.v1
                            FROM a JOIN b_diff ON a.v = b_diff.k
                            CROSS JOIN LATERAL (SELECT a.id + b_diff.other_id s, t1.v1 FROM t1 WHERE t1.x = a.id AND t1.y = b_diff.other_id) lat
                            ORDER BY 1, 2, 3, 4""",
                    """
                            SELECT a.id aid, b.id bid, lat.s, lat.v1
                            FROM a JOIN b ON a.v = b.k
                            CROSS JOIN LATERAL (SELECT a.id + b.id s, t1.v1 FROM t1 WHERE t1.x = a.id AND t1.y = b.id) lat
                            ORDER BY 1, 2, 3, 4"""
            );
        });
    }

    @Test
    public void testFullJoinByteShortBooleanCharNoPhantoms() throws Exception {
        assertMemoryLeak(() -> {
            // BYTE: o={0,1,2}, l={(0,10)}, r={(0,100)}
            execute("CREATE TABLE o_byte (b BYTE)");
            execute("INSERT INTO o_byte VALUES (0), (1), (2)");
            execute("CREATE TABLE l_byte (k BYTE, lv INT)");
            execute("INSERT INTO l_byte VALUES (0, 10)");
            execute("CREATE TABLE r_byte (k BYTE, rv INT)");
            execute("INSERT INTO r_byte VALUES (0, 100)");

            final String expectedByte = """
                    b\tlk\tlv\trk\trv
                    0\t0\t10\t0\t100
                    1\t0\tnull\t0\t100
                    1\t0\t10\t0\tnull
                    2\t0\tnull\t0\t100
                    2\t0\t10\t0\tnull
                    """;

            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns(expectedByte);

            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o CROSS JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                    ) sub
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns(expectedByte);

            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o LEFT JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .returns(expectedByte);

            // WHERE l.lv IS NULL (inner and outer): b=0 must have 0 rows, b=1 and b=2 keep their unmatched right rows
            final String expectedOnlyUnmatchedRight = """
                    b\tlk\tlv\trk\trv
                    1\t0\tnull\t0\t100
                    2\t0\tnull\t0\t100
                    """;
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                        WHERE l.lv IS NULL
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns(expectedOnlyUnmatchedRight);

            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    WHERE sub.lv IS NULL
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns(expectedOnlyUnmatchedRight);

            // Single-sided WHERE r.rv IS NOT NULL (Pass 1b does not reduce FULL JOIN)
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                        WHERE r.rv IS NOT NULL
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            0\t0\t10\t0\t100
                            1\t0\tnull\t0\t100
                            2\t0\tnull\t0\t100
                            """);

            // Outer table without 0: unmatched right rows must not be dropped
            execute("CREATE TABLE o_byte_nozero (b BYTE)");
            execute("INSERT INTO o_byte_nozero VALUES (1), (2)");
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte_nozero o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            1\t0\tnull\t0\t100
                            1\t0\t10\t0\tnull
                            2\t0\tnull\t0\t100
                            2\t0\t10\t0\tnull
                            """);

            // Pass 3 lifting when WHERE equates non-nullable BYTE column to outer ref (both INNER and LEFT LATERAL)
            // For o.b=0: l.k=0 holds for the matched row (0,10,0,100); for o.b=1,2: l.k=0 != o.b (including NULL-extended l.k=0)
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                        WHERE l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            0\t0\t10\t0\t100
                            """);

            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte o LEFT JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                        WHERE l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .returns("""
                            b\tlk\tlv\trk\trv
                            0\t0\t10\t0\t100
                            1\t0\tnull\t0\tnull
                            2\t0\tnull\t0\tnull
                            """);

            // Wildcard SELECT * must not expose the internal marker column
            assertQuery("""
                    SELECT o.b, sub.*
                    FROM o_byte o JOIN LATERAL (
                        SELECT *
                        FROM l_byte l FULL JOIN r_byte r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.k, sub.lv, sub.k1, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tk\tlv\tk1\trv
                            0\t0\t10\t0\t100
                            1\t0\tnull\t0\t100
                            1\t0\t10\t0\tnull
                            2\t0\tnull\t0\t100
                            2\t0\t10\t0\tnull
                            """);

            // BYTE projected only in SELECT while INT is correlated in ON
            execute("CREATE TABLE o_byte_proj (id INT, b BYTE)");
            execute("INSERT INTO o_byte_proj VALUES (0, 0), (1, 0), (1, 1)");
            execute("CREATE TABLE l_int (k INT, lv INT)");
            execute("INSERT INTO l_int VALUES (0, 10)");
            execute("CREATE TABLE r_int (k INT, rv INT)");
            execute("INSERT INTO r_int VALUES (0, 100)");
            assertQuery("""
                    SELECT o.id, o.b, sub.ob, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_byte_proj o JOIN LATERAL (
                        SELECT o.b AS ob, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_int l FULL JOIN r_int r ON l.k = r.k AND l.k = o.id
                    ) sub ON true
                    ORDER BY o.id, o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            id\tb\tob\tlk\tlv\trk\trv
                            0\t0\t0\t0\t10\t0\t100
                            1\t0\t0\tnull\tnull\t0\t100
                            1\t0\t0\t0\t10\tnull\tnull
                            1\t1\t1\tnull\tnull\t0\t100
                            1\t1\t1\t0\t10\tnull\tnull
                            """);

            // SHORT
            execute("CREATE TABLE o_short (b SHORT)");
            execute("INSERT INTO o_short VALUES (0), (1), (2)");
            execute("CREATE TABLE l_short (k SHORT, lv INT)");
            execute("INSERT INTO l_short VALUES (0, 10)");
            execute("CREATE TABLE r_short (k SHORT, rv INT)");
            execute("INSERT INTO r_short VALUES (0, 100)");
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_short o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_short l FULL JOIN r_short r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns(expectedByte);

            // BOOLEAN
            execute("CREATE TABLE o_bool (b BOOLEAN)");
            execute("INSERT INTO o_bool VALUES (false), (true)");
            execute("CREATE TABLE l_bool (k BOOLEAN, lv INT)");
            execute("INSERT INTO l_bool VALUES (false, 10)");
            execute("CREATE TABLE r_bool (k BOOLEAN, rv INT)");
            execute("INSERT INTO r_bool VALUES (false, 100)");
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_bool o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_bool l FULL JOIN r_bool r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            false\tfalse\t10\tfalse\t100
                            true\tfalse\tnull\tfalse\t100
                            true\tfalse\t10\tfalse\tnull
                            """);

            // CHAR
            execute("CREATE TABLE o_char (b CHAR)");
            execute("INSERT INTO o_char VALUES (0::CHAR), ('a'), ('b')");
            execute("CREATE TABLE l_char (k CHAR, lv INT)");
            execute("INSERT INTO l_char VALUES (0::CHAR, 10)");
            execute("CREATE TABLE r_char (k CHAR, rv INT)");
            execute("INSERT INTO r_char VALUES (0::CHAR, 100)");
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_char o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_char l FULL JOIN r_char r ON l.k = r.k AND l.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            \t\t10\t\t100
                            a\t\tnull\t\t100
                            a\t\t10\t\tnull
                            b\t\tnull\t\t100
                            b\t\t10\t\tnull
                            """);
        });
    }

    @Test
    public void testFullJoinChainedAndMixedJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (b BYTE)");
            execute("INSERT INTO o VALUES (0), (1), (2)");
            execute("CREATE TABLE l (k BYTE, lv INT)");
            execute("INSERT INTO l VALUES (0, 10), (1, 11)");
            execute("CREATE TABLE r (k BYTE, rv INT)");
            execute("INSERT INTO r VALUES (0, 100), (2, 102)");
            execute("CREATE TABLE s (k BYTE, sv INT)");
            execute("INSERT INTO s VALUES (0, 1_000), (2, 1_002)");

            // Two chained FULL JOINs:
            // o.b=0: l(0,10)-r(0,100) matches s(0,1000); l(1,11)-null; null-r(2,102) matches s(2,1002)
            // o.b=1: l(0,10)-null; l(1,11)-null; null-r(0,100) matches s(0,1000); null-r(2,102) matches s(2,1002)
            // o.b=2: l(0,10)-null; l(1,11)-null; null-r(0,100) matches s(0,1000); null-r(2,102) matches s(2,1002)
            assertQuery("""
                    SELECT o.b, sub.lv, sub.rv, sub.sv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, r.rv, s.sv
                        FROM l
                        FULL JOIN r ON l.k = r.k AND l.k = o.b
                        FULL JOIN s ON s.k = r.k AND r.rv IS NOT NULL
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.rv, sub.sv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\trv\tsv
                            0\tnull\t102\t1002
                            0\t10\t100\t1000
                            0\t11\tnull\tnull
                            1\tnull\t100\t1000
                            1\tnull\t102\t1002
                            1\t10\tnull\tnull
                            1\t11\tnull\tnull
                            2\tnull\t100\t1000
                            2\tnull\t102\t1002
                            2\t10\tnull\tnull
                            2\t11\tnull\tnull
                            """);

            // Chained FULL JOIN where s also has unmatched right rows (all 3 tag branches active!)
            execute("CREATE TABLE s2 (k BYTE, sv INT)");
            execute("INSERT INTO s2 VALUES (0, 1_000), (3, 1_003)");
            assertQuery("""
                    SELECT o.b, sub.lv, sub.rv, sub.sv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, r.rv, s2.sv
                        FROM l
                        FULL JOIN r ON l.k = r.k AND l.k = o.b
                        FULL JOIN s2 ON s2.k = r.k AND r.rv IS NOT NULL AND s2.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.rv, sub.sv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\trv\tsv
                            0\tnull\tnull\t1003
                            0\tnull\t102\tnull
                            0\t10\t100\t1000
                            0\t11\tnull\tnull
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t1003
                            1\tnull\t100\tnull
                            1\tnull\t102\tnull
                            1\t10\tnull\tnull
                            1\t11\tnull\tnull
                            2\tnull\tnull\t1000
                            2\tnull\tnull\t1003
                            2\tnull\t100\tnull
                            2\tnull\t102\tnull
                            2\t10\tnull\tnull
                            2\t11\tnull\tnull
                            """);

            // FULL JOIN -> uncorrelated LEFT JOIN -> FULL JOIN
            execute("CREATE TABLE u (k BYTE, uv INT)");
            execute("INSERT INTO u VALUES (0, 50)");
            assertQuery("""
                    SELECT o.b, sub.lv, sub.rv, sub.uv, sub.sv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, r.rv, u.uv, s2.sv
                        FROM l
                        FULL JOIN r ON l.k = r.k AND l.k = o.b
                        LEFT JOIN u ON u.k = l.k AND l.lv IS NOT NULL
                        FULL JOIN s2 ON s2.k = u.k AND u.uv IS NOT NULL AND s2.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.rv, sub.uv, sub.sv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\trv\tuv\tsv
                            0\tnull\tnull\tnull\t1003
                            0\tnull\t102\tnull\tnull
                            0\t10\t100\t50\t1000
                            0\t11\tnull\tnull\tnull
                            1\tnull\tnull\tnull\t1000
                            1\tnull\tnull\tnull\t1003
                            1\tnull\t100\tnull\tnull
                            1\tnull\t102\tnull\tnull
                            1\t10\tnull\t50\tnull
                            1\t11\tnull\tnull\tnull
                            2\tnull\tnull\tnull\t1000
                            2\tnull\tnull\tnull\t1003
                            2\tnull\t100\tnull\tnull
                            2\tnull\t102\tnull\tnull
                            2\t10\tnull\t50\tnull
                            2\t11\tnull\tnull\tnull
                            """);

            // FULL JOIN -> RIGHT JOIN: RIGHT JOIN resets tag to single branch (Hash Join to outerRef)
            assertQuery("""
                    SELECT o.b, sub.lv, sub.rv, sub.sv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, r.rv, s2.sv
                        FROM l
                        FULL JOIN r ON l.k = r.k AND l.k = o.b
                        RIGHT JOIN s2 ON s2.k = r.k AND r.rv IS NOT NULL AND s2.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.rv, sub.sv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\trv\tsv
                            0\tnull\tnull\t1003
                            0\t10\t100\t1000
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t1003
                            2\tnull\tnull\t1000
                            2\tnull\tnull\t1003
                            """);

            // RIGHT JOIN -> FULL JOIN: RIGHT JOIN's slave must get a marker before the later FULL JOIN
            assertQuery("""
                    SELECT o.b, sub.lv, sub.rv, sub.sv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, r.rv, s2.sv
                        FROM l
                        RIGHT JOIN r ON l.k = r.k AND l.k = o.b
                        FULL JOIN s2 ON s2.k = r.k AND r.rv IS NOT NULL AND s2.k = o.b
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.rv, sub.sv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\trv\tsv
                            0\tnull\tnull\t1003
                            0\tnull\t102\tnull
                            0\t10\t100\t1000
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t1003
                            1\tnull\t100\tnull
                            1\tnull\t102\tnull
                            2\tnull\tnull\t1000
                            2\tnull\tnull\t1003
                            2\tnull\t100\tnull
                            2\tnull\t102\tnull
                            """);

            // FULL JOIN -> ON-correlated INNER JOIN -> FULL JOIN (exercises isOnCorrelated && isTagExpression)
            assertQuery("""
                    SELECT o.b, sub.lv, sub.rv, sub.uv, sub.sv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, r.rv, u.uv, s2.sv
                        FROM l
                        FULL JOIN r ON l.k = r.k AND l.k = o.b
                        JOIN u ON u.k = o.b
                        FULL JOIN s2 ON s2.k = u.k
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.rv, sub.uv, sub.sv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\trv\tuv\tsv
                            0\tnull\tnull\tnull\t1003
                            0\tnull\t102\t50\t1000
                            0\t10\t100\t50\t1000
                            0\t11\tnull\t50\t1000
                            1\tnull\tnull\tnull\t1000
                            1\tnull\tnull\tnull\t1003
                            2\tnull\tnull\tnull\t1000
                            2\tnull\tnull\tnull\t1003
                            """);
        });
    }

    @Test
    public void testFullJoinCorrelatedSubqueryTagSources() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (b BYTE)");
            execute("INSERT INTO o VALUES (0), (1), (2)");
            execute("CREATE TABLE l (k BYTE, lv INT)");
            execute("INSERT INTO l VALUES (0, 10)");
            execute("CREATE TABLE l2 (k BYTE, lv INT)");
            execute("INSERT INTO l2 VALUES (1, 20)");
            execute("CREATE TABLE r (k BYTE, rv INT)");
            execute("INSERT INTO r VALUES (0, 100)");
            execute("CREATE TABLE s (k BYTE, sv INT)");
            execute("INSERT INTO s VALUES (0, 1_000)");

            // 1. Correlated FROM subquery (simple projection) + FULL JOIN
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, f.lv, r.k AS rk, r.rv
                        FROM (SELECT l.k, l.lv FROM l WHERE l.k = o.b) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            0\t0\t10\t0\t100
                            1\t0\tnull\t0\t100
                            2\t0\tnull\t0\t100
                            """);

            // 2. Correlated FROM subquery with bare wildcard SELECT * + FULL JOIN
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, f.lv, r.k AS rk, r.rv
                        FROM (SELECT * FROM l WHERE l.k = o.b) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            0\t0\t10\t0\t100
                            1\t0\tnull\t0\t100
                            2\t0\tnull\t0\t100
                            """);

            // 3. Unaliased correlated FROM subquery + FULL JOIN
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT lk, lv, r.k AS rk, r.rv
                        FROM (SELECT l.k AS lk, l.lv FROM l WHERE l.k = o.b)
                        FULL JOIN r ON lk = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            0\t0\t10\t0\t100
                            1\t0\tnull\t0\t100
                            2\t0\tnull\t0\t100
                            """);

            // 4. Correlated FROM subquery with GROUP BY + FULL JOIN (exercises 2-layer wrapper)
            assertQuery("""
                    SELECT o.b, sub.lk, sub.cnt, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, f.cnt, r.k AS rk, r.rv
                        FROM (SELECT l.k, count(*) AS cnt FROM l WHERE l.k = o.b GROUP BY l.k) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.cnt, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tcnt\trk\trv
                            0\t0\t1\t0\t100
                            1\t0\tnull\t0\t100
                            2\t0\tnull\t0\t100
                            """);

            // 5. Correlated FROM subquery with DISTINCT + FULL JOIN (exercises 2-layer wrapper)
            assertQuery("""
                    SELECT o.b, sub.lk, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, r.k AS rk, r.rv
                        FROM (SELECT DISTINCT l.k FROM l WHERE l.k = o.b) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\trk\trv
                            0\t0\t0\t100
                            1\t0\t0\t100
                            2\t0\t0\t100
                            """);

            // 6. Correlated FROM subquery with UNION ALL + FULL JOIN (exercises 2-layer wrapper over set-op)
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, f.lv, r.k AS rk, r.rv
                        FROM (
                            SELECT l.k, l.lv FROM l WHERE l.k = o.b
                            UNION ALL
                            SELECT l2.k, l2.lv FROM l2 WHERE l2.k = o.b
                        ) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trk\trv
                            0\t0\t10\t0\t100
                            1\t0\tnull\t0\t100
                            1\t1\t20\t0\tnull
                            2\t0\tnull\t0\t100
                            """);

            // 7. Correlated INNER JOIN subquery before FULL JOIN
            assertQuery("""
                    SELECT o.b, sub.lv, sub.l2v, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, m.lv AS l2v, r.rv
                        FROM l
                        JOIN (SELECT l2.k, l2.lv FROM l2 WHERE l2.k = o.b) m ON true
                        FULL JOIN r ON r.k = m.k
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.l2v, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\tl2v\trv
                            0\tnull\tnull\t100
                            1\tnull\tnull\t100
                            1\t10\t20\tnull
                            2\tnull\tnull\t100
                            """);

            // 8. Promoted scalar-aggregate INNER subquery before FULL JOIN (isMasterTagRequired must be true)
            assertQuery("""
                    SELECT o.b, sub.lv, sub.mv, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, m.mv, r.rv
                        FROM l
                        JOIN (SELECT max(l2.lv) AS mv FROM l2 WHERE l2.k = o.b) m ON true
                        FULL JOIN r ON r.k = l.k AND m.mv IS NOT NULL
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.mv, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\tmv\trv
                            0\tnull\tnull\t100
                            0\t10\tnull\tnull
                            1\t10\t20\t100
                            2\tnull\tnull\t100
                            2\t10\tnull\tnull
                            """);

            assertQuery("""
                    SELECT o.b, sub.lv, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, r.rv
                        FROM l
                        JOIN (SELECT count(*) AS cnt FROM l2 WHERE l2.k = o.b) m ON true
                        FULL JOIN r ON r.k = l.k AND m.cnt > 0
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\trv
                            0\tnull\t100
                            0\t10\tnull
                            1\t10\t100
                            2\tnull\t100
                            2\t10\tnull
                            """);

            // 9. Correlated FULL JOIN slave subquery followed by another FULL JOIN
            assertQuery("""
                    SELECT o.b, sub.lv, sub.l2v, sub.sv
                    FROM o JOIN LATERAL (
                        SELECT l.lv, m.lv AS l2v, s.sv
                        FROM l
                        FULL JOIN (SELECT l2.k, l2.lv FROM l2 WHERE l2.k = o.b) m ON l.k = m.k
                        FULL JOIN s ON s.k = m.k AND m.lv IS NOT NULL
                    ) sub ON true
                    ORDER BY o.b, sub.lv, sub.l2v, sub.sv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlv\tl2v\tsv
                            0\tnull\tnull\t1000
                            0\t10\tnull\tnull
                            1\tnull\tnull\t1000
                            1\tnull\t20\tnull
                            1\t10\tnull\tnull
                            2\tnull\tnull\t1000
                            2\t10\tnull\tnull
                            """);

            // 10. Correlated FROM subquery with non-aggregate GROUP BY + FULL JOIN
            assertQuery("""
                    SELECT o.b, sub.lk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, r.rv
                        FROM (SELECT l.k FROM l WHERE l.k = o.b GROUP BY l.k) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\trv
                            0\t0\t100
                            1\t0\t100
                            2\t0\t100
                            """);

            // 11. Correlated FROM subquery with ORDER BY + LIMIT 1 (window compensation) + FULL JOIN
            execute("CREATE TABLE l_multi (k BYTE, lv INT)");
            execute("INSERT INTO l_multi VALUES (0, 10), (0, 30)");
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, f.lv, r.rv
                        FROM (SELECT l_multi.k, l_multi.lv FROM l_multi WHERE l_multi.k = o.b ORDER BY l_multi.lv DESC LIMIT 1) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trv
                            0\t0\t30\t100
                            1\t0\tnull\t100
                            2\t0\tnull\t100
                            """);

            // 12. Correlated FROM subquery with LATEST ON + FULL JOIN
            execute("CREATE TABLE l_ts (ts TIMESTAMP, sym SYMBOL, k BYTE, lv INT) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO l_ts VALUES
                        ('2024-01-01T00:00:00Z', 's1', 0, 10),
                        ('2024-01-01T00:01:00Z', 's1', 0, 20)
                    """);
            assertQuery("""
                    SELECT o.b, sub.lk, sub.lv, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.k AS lk, f.lv, r.rv
                        FROM (SELECT k, lv FROM l_ts WHERE k = o.b LATEST ON ts PARTITION BY sym) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.lk, sub.lv, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tlk\tlv\trv
                            0\t0\t20\t100
                            1\t0\tnull\t100
                            2\t0\tnull\t100
                            """);

            // 13. Correlated FROM subquery explicitly projecting outer column o.b (exercises existing user-column branch in addBranchTagMarker)
            assertQuery("""
                    SELECT o.b, sub.ob, sub.lk, sub.lv, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT f.ob, f.k AS lk, f.lv, r.rv
                        FROM (SELECT o.b AS ob, l.k, l.lv FROM l WHERE l.k = o.b) f
                        FULL JOIN r ON f.k = r.k
                    ) sub ON true
                    ORDER BY o.b, sub.ob, sub.lk, sub.lv, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            b\tob\tlk\tlv\trv
                            0\t0\t0\t10\t100
                            1\t0\t0\tnull\t100
                            2\t0\t0\tnull\t100
                            """);
        });
    }

    @Test
    public void testFullJoinNonCoalesceableTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l_t (k INT, lv INT)");
            execute("INSERT INTO l_t VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE r_t (k INT, rv INT)");
            execute("INSERT INTO r_t VALUES (1, 100), (3, 300)");

            // 1. BINARY (non-null via from_base64, ON-correlated + SELECT-only + single-sided WHERE)
            execute("CREATE TABLE o_bin (id INT, b BINARY)");
            execute("INSERT INTO o_bin VALUES (1, from_base64('QQ==')), (2, from_base64('QkI='))");
            assertQuery("""
                    SELECT o.id, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_bin o JOIN LATERAL (
                        SELECT l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = length(o.b)
                    ) sub ON true
                    ORDER BY 1, 2, 3, 4, 5
                    """)
                    .expectSize()
                    .returns("""
                            id\tlk\tlv\trk\trv
                            1\tnull\tnull\t3\t300
                            1\t1\t10\t1\t100
                            1\t2\t20\tnull\tnull
                            2\tnull\tnull\t1\t100
                            2\tnull\tnull\t3\t300
                            2\t1\t10\tnull\tnull
                            2\t2\t20\tnull\tnull
                            """);

            assertQuery("""
                    SELECT o.id, length(sub.ob) AS blen, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_bin o JOIN LATERAL (
                        SELECT o.b AS ob, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = o.id
                    ) sub ON true
                    ORDER BY 1, 3, 4, 5, 6
                    """)
                    .expectSize()
                    .returns("""
                            id\tblen\tlk\tlv\trk\trv
                            1\t1\tnull\tnull\t3\t300
                            1\t1\t1\t10\t1\t100
                            1\t1\t2\t20\tnull\tnull
                            2\t2\tnull\tnull\t1\t100
                            2\t2\tnull\tnull\t3\t300
                            2\t2\t1\t10\tnull\tnull
                            2\t2\t2\t20\tnull\tnull
                            """);

            assertQuery("""
                    SELECT o.id, length(sub.ob) AS blen, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_bin o JOIN LATERAL (
                        SELECT o.b AS ob, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = o.id
                        WHERE l.lv IS NOT NULL
                    ) sub ON true
                    ORDER BY 1, 3, 4, 5, 6
                    """)
                    .expectSize()
                    .returns("""
                            id\tblen\tlk\tlv\trk\trv
                            1\t1\t1\t10\t1\t100
                            1\t1\t2\t20\tnull\tnull
                            2\t2\t1\t10\tnull\tnull
                            2\t2\t2\t20\tnull\tnull
                            """);

            // 2. DOUBLE[] and DOUBLE[][]
            execute("CREATE TABLE o_arr1 (id INT, a DOUBLE[])");
            execute("INSERT INTO o_arr1 VALUES (1, ARRAY[1.0]), (2, ARRAY[3.0, 4.0])");
            assertQuery("""
                    SELECT o.id, sub.oa, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_arr1 o JOIN LATERAL (
                        SELECT o.a AS oa, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = array_count(o.a)
                    ) sub ON true
                    ORDER BY 1, 3, 4, 5, 6
                    """)
                    .expectSize()
                    .returns("""
                            id\toa\tlk\tlv\trk\trv
                            1\t[1.0]\tnull\tnull\t3\t300
                            1\t[1.0]\t1\t10\t1\t100
                            1\t[1.0]\t2\t20\tnull\tnull
                            2\t[3.0,4.0]\tnull\tnull\t1\t100
                            2\t[3.0,4.0]\tnull\tnull\t3\t300
                            2\t[3.0,4.0]\t1\t10\tnull\tnull
                            2\t[3.0,4.0]\t2\t20\tnull\tnull
                            """);

            execute("CREATE TABLE o_arr2 (id INT, a DOUBLE[][])");
            execute("INSERT INTO o_arr2 VALUES (1, ARRAY[[1.0, 2.0]]), (2, ARRAY[[3.0, 4.0], [5.0, 6.0]])");
            assertQuery("""
                    SELECT o.id, sub.oa, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_arr2 o JOIN LATERAL (
                        SELECT o.a AS oa, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = dim_length(o.a, 1)
                    ) sub ON true
                    ORDER BY 1, 3, 4, 5, 6
                    """)
                    .expectSize()
                    .returns("""
                            id\toa\tlk\tlv\trk\trv
                            1\t[[1.0,2.0]]\tnull\tnull\t3\t300
                            1\t[[1.0,2.0]]\t1\t10\t1\t100
                            1\t[[1.0,2.0]]\t2\t20\tnull\tnull
                            2\t[[3.0,4.0],[5.0,6.0]]\tnull\tnull\t1\t100
                            2\t[[3.0,4.0],[5.0,6.0]]\tnull\tnull\t3\t300
                            2\t[[3.0,4.0],[5.0,6.0]]\t1\t10\tnull\tnull
                            2\t[[3.0,4.0],[5.0,6.0]]\t2\t20\tnull\tnull
                            """);

            // 3. GEOHASH across all 4 storage widths (GEOBYTE, GEOSHORT, GEOINT, GEOLONG)
            execute("CREATE TABLE o_geo (id INT, g1 GEOHASH(1c), g3 GEOHASH(3c), g5 GEOHASH(5c), g9 GEOHASH(9c))");
            execute("INSERT INTO o_geo VALUES (1, #u, #u33, #u33dc, #u33dc0000), (2, #g, #gcp, #gcpvj, #gcpvj0000)");
            execute("CREATE TABLE l_geo (k GEOHASH(5c), lv INT)");
            execute("INSERT INTO l_geo VALUES (#u33dc, 10)");
            execute("CREATE TABLE r_geo (k GEOHASH(5c), rv INT)");
            execute("INSERT INTO r_geo VALUES (#u33dc, 100)");

            assertQuery("""
                    SELECT o.id, sub.lv, sub.rv
                    FROM o_geo o JOIN LATERAL (
                        SELECT l.lv, r.rv
                        FROM l_geo l FULL JOIN r_geo r ON l.k = r.k AND l.k = o.g5
                    ) sub ON true
                    ORDER BY 1, 2, 3
                    """)
                    .expectSize()
                    .returns("""
                            id\tlv\trv
                            1\t10\t100
                            2\tnull\t100
                            2\t10\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.g1, sub.g3, sub.g9, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_geo o JOIN LATERAL (
                        SELECT o.g1, o.g3, o.g9, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = o.id
                    ) sub ON true
                    ORDER BY 1, 5, 6, 7, 8
                    """)
                    .expectSize()
                    .returns("""
                            id\tg1\tg3\tg9\tlk\tlv\trk\trv
                            1\tu\tu33\tu33dc0000\tnull\tnull\t3\t300
                            1\tu\tu33\tu33dc0000\t1\t10\t1\t100
                            1\tu\tu33\tu33dc0000\t2\t20\tnull\tnull
                            2\tg\tgcp\tgcpvj0000\tnull\tnull\t1\t100
                            2\tg\tgcp\tgcpvj0000\tnull\tnull\t3\t300
                            2\tg\tgcp\tgcpvj0000\t1\t10\tnull\tnull
                            2\tg\tgcp\tgcpvj0000\t2\t20\tnull\tnull
                            """);

            // 4. LONG128
            execute("CREATE TABLE o_l128 (id INT, x LONG128)");
            execute("INSERT INTO o_l128 VALUES (1, to_long128(1, 2)), (2, to_long128(3, 4))");
            execute("CREATE TABLE l_l128 (k LONG128, lv INT)");
            execute("INSERT INTO l_l128 VALUES (to_long128(1, 2), 10)");
            execute("CREATE TABLE r_l128 (k LONG128, rv INT)");
            execute("INSERT INTO r_l128 VALUES (to_long128(1, 2), 100)");

            assertQuery("""
                    SELECT o.id, sub.lv, sub.rv
                    FROM o_l128 o JOIN LATERAL (
                        SELECT l.lv, r.rv
                        FROM l_l128 l FULL JOIN r_l128 r ON l.k = r.k AND l.k = o.x
                    ) sub ON true
                    ORDER BY 1, 2, 3
                    """)
                    .expectSize()
                    .returns("""
                            id\tlv\trv
                            1\t10\t100
                            2\tnull\t100
                            2\t10\tnull
                            """);

            // 5. INTERVAL
            assertQuery("""
                    WITH o AS (
                        SELECT 1 AS id, interval('2024-01-01T00:00:00Z', '2024-01-02T00:00:00Z') AS iv
                        UNION ALL
                        SELECT 2 AS id, interval('2024-01-03T00:00:00Z', '2024-01-04T00:00:00Z') AS iv
                    )
                    SELECT o.id, sub.oiv, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT o.iv AS oiv, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = o.id AND o.iv IS NOT NULL
                    ) sub ON true
                    ORDER BY 1, 3, 4, 5, 6
                    """)
                    .expectSize()
                    .returns("""
                            id\toiv\tlk\tlv\trk\trv
                            1\t('2024-01-01T00:00:00.000Z', '2024-01-02T00:00:00.000Z')\tnull\tnull\t3\t300
                            1\t('2024-01-01T00:00:00.000Z', '2024-01-02T00:00:00.000Z')\t1\t10\t1\t100
                            1\t('2024-01-01T00:00:00.000Z', '2024-01-02T00:00:00.000Z')\t2\t20\tnull\tnull
                            2\t('2024-01-03T00:00:00.000Z', '2024-01-04T00:00:00.000Z')\tnull\tnull\t1\t100
                            2\t('2024-01-03T00:00:00.000Z', '2024-01-04T00:00:00.000Z')\tnull\tnull\t3\t300
                            2\t('2024-01-03T00:00:00.000Z', '2024-01-04T00:00:00.000Z')\t1\t10\tnull\tnull
                            2\t('2024-01-03T00:00:00.000Z', '2024-01-04T00:00:00.000Z')\t2\t20\tnull\tnull
                            """);

            // 6. NULL-typed outer column
            assertQuery("""
                    WITH o AS (
                        SELECT 1 AS id, NULL AS n
                        UNION ALL
                        SELECT 2 AS id, NULL AS n
                    )
                    SELECT o.id, sub.on_col, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o JOIN LATERAL (
                        SELECT o.n AS on_col, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_t l FULL JOIN r_t r ON l.k = r.k AND l.k = o.id AND o.n IS NULL
                    ) sub ON true
                    ORDER BY 1, 3, 4, 5, 6
                    """)
                    .expectSize()
                    .returns("""
                            id\ton_col\tlk\tlv\trk\trv
                            1\tnull\tnull\tnull\t3\t300
                            1\tnull\t1\t10\t1\t100
                            1\tnull\t2\t20\tnull\tnull
                            2\tnull\tnull\tnull\t1\t100
                            2\tnull\tnull\tnull\t3\t300
                            2\tnull\t1\t10\tnull\tnull
                            2\tnull\t2\t20\tnull\tnull
                            """);
        });
    }

    @Test
    public void testFullJoinNullKeysNestedLateralAndPlans() throws Exception {
        assertMemoryLeak(() -> {
            // Multi-column outer keys mixing NULL / NaN with non-nullable BYTE (0 and 1)
            execute("CREATE TABLE o_mix (id INT, d DOUBLE, b BYTE)");
            execute("INSERT INTO o_mix VALUES (NULL, NULL, 0), (NULL, NULL, 1), (0, 1.0, 0), (1, NULL, 1)");
            execute("CREATE TABLE l_int (k INT, lv INT)");
            execute("INSERT INTO l_int VALUES (0, 10)");
            execute("CREATE TABLE r_int (k INT, rv INT)");
            execute("INSERT INTO r_int VALUES (0, 100)");

            assertQuery("""
                    SELECT o.id, o.d, o.b, sub.ob, sub.lk, sub.lv, sub.rk, sub.rv
                    FROM o_mix o JOIN LATERAL (
                        SELECT o.b AS ob, o.d AS od, l.k AS lk, l.lv, r.k AS rk, r.rv
                        FROM l_int l FULL JOIN r_int r ON l.k = r.k AND l.k = o.id
                    ) sub ON true
                    ORDER BY o.id, o.d, o.b, sub.lk, sub.lv, sub.rk, sub.rv
                    """)
                    .expectSize()
                    .returns("""
                            id\td\tb\tob\tlk\tlv\trk\trv
                            null\tnull\t0\t0\tnull\tnull\t0\t100
                            null\tnull\t0\t0\t0\t10\tnull\tnull
                            null\tnull\t1\t1\tnull\tnull\t0\t100
                            null\tnull\t1\t1\t0\t10\tnull\tnull
                            0\t1.0\t0\t0\t0\t10\t0\t100
                            1\tnull\t1\t1\tnull\tnull\t0\t100
                            1\tnull\t1\t1\t0\t10\tnull\tnull
                            """);

            // Nested LATERAL inside LATERAL where both levels have FULL JOIN over BYTE
            execute("CREATE TABLE o1 (b1 BYTE)");
            execute("INSERT INTO o1 VALUES (0), (1)");
            execute("CREATE TABLE o2 (b2 BYTE)");
            execute("INSERT INTO o2 VALUES (0), (1)");
            execute("CREATE TABLE l_b (k BYTE, lv INT)");
            execute("INSERT INTO l_b VALUES (0, 10)");
            execute("CREATE TABLE r_b (k BYTE, rv INT)");
            execute("INSERT INTO r_b VALUES (0, 100)");

            assertQuery("""
                    SELECT o1.b1, mid.b2, mid.lv, mid.rv
                    FROM o1 JOIN LATERAL (
                        SELECT o2.b2, inner_sub.lv, inner_sub.rv
                        FROM o2 JOIN LATERAL (
                            SELECT l.lv, r.rv
                            FROM l_b l FULL JOIN r_b r ON l.k = r.k AND l.k = o1.b1 AND r.k = o2.b2
                        ) inner_sub ON true
                    ) mid ON true
                    ORDER BY o1.b1, mid.b2, mid.lv, mid.rv
                    """)
                    .expectSize()
                    .returns("""
                            b1\tb2\tlv\trv
                            0\t0\t10\t100
                            0\t1\tnull\t100
                            0\t1\t10\tnull
                            1\t0\tnull\t100
                            1\t0\t10\tnull
                            1\t1\tnull\t100
                            1\t1\t10\tnull
                            """);

            // Nested LATERAL inside LATERAL where the inner body has chained FULL JOINs over BYTE
            // (exercises wrapWithOuterRefCopy's isOuterRefCopyWrapper branch with needsMarker=true)
            execute("CREATE TABLE s_b (k BYTE, sv INT)");
            execute("INSERT INTO s_b VALUES (0, 1_000)");
            assertQuery("""
                    SELECT o1.b1, mid.b2, mid.lv, mid.rv, mid.sv
                    FROM o1 JOIN LATERAL (
                        SELECT o2.b2, inner_sub.lv, inner_sub.rv, inner_sub.sv
                        FROM o2 JOIN LATERAL (
                            SELECT l.lv, r.rv, s.sv
                            FROM l_b l
                            FULL JOIN r_b r ON l.k = r.k AND l.k = o1.b1 AND r.k = o2.b2
                            FULL JOIN s_b s ON s.k = r.k AND r.rv IS NOT NULL AND s.k = o1.b1 AND s.k = o2.b2
                        ) inner_sub ON true
                    ) mid ON true
                    ORDER BY o1.b1, mid.b2, mid.lv, mid.rv, mid.sv
                    """)
                    .expectSize()
                    .returns("""
                            b1\tb2\tlv\trv\tsv
                            0\t0\t10\t100\t1000
                            0\t1\tnull\tnull\t1000
                            0\t1\tnull\t100\tnull
                            0\t1\t10\tnull\tnull
                            1\t0\tnull\tnull\t1000
                            1\t0\tnull\t100\tnull
                            1\t0\t10\tnull\tnull
                            1\t1\tnull\tnull\t1000
                            1\t1\tnull\t100\tnull
                            1\t1\t10\tnull\tnull
                            """);

            // Plan checks:
            // 1. Single FULL JOIN keeps Hash Full Outer Join and does not emit coalesce()
            assertQuery("""
                    SELECT o1.b1, sub.lv, sub.rv
                    FROM o1 JOIN LATERAL (
                        SELECT l.lv, r.rv
                        FROM l_b l FULL JOIN r_b r ON l.k = r.k AND l.k = o1.b1
                    ) sub ON true
                    ORDER BY 1, 2, 3
                    """)
                    .withPlanContaining("Hash Full Outer Join")
                    .withBatchPlanContaining("Hash Full Join")
                    .expectSize()
                    .returns("""
                            b1\tlv\trv
                            0\t10\t100
                            1\tnull\t100
                            1\t10\tnull
                            """);

            // 2. RIGHT JOIN without FULL JOIN must not introduce any presence marker and keeps Hash Join
            assertQuery("""
                    SELECT o1.b1, sub.lv, sub.rv
                    FROM o1 JOIN LATERAL (
                        SELECT l.lv, r.rv
                        FROM l_b l RIGHT JOIN r_b r ON l.k = r.k AND l.k = o1.b1
                    ) sub ON true
                    ORDER BY 1, 2, 3
                    """)
                    .withPlanContaining("Hash Right Outer Join")
                    .withPlanNotContaining("__qdb_tag_present__")
                    .withBatchPlanContaining("Hash Right Join")
                    .withBatchPlanNotContaining("__qdb_tag_present__", "__qdb_outer_ref__marker")
                    .expectSize()
                    .returns("""
                            b1\tlv\trv
                            0\t10\t100
                            1\tnull\t100
                            """);
        });
    }

    @Test
    public void testOuterRightAndFullJoinAfterDirectScalarCountLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");
            execute("CREATE TABLE l (k INT, lv INT)");
            execute("INSERT INTO l VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE r (k INT, rv INT)");
            execute("INSERT INTO r VALUES (1, 100), (1, 100), (3, 300)");
            execute("CREATE TABLE r2 (k INT, r2v INT)");
            execute("INSERT INTO r2 VALUES (1, 1000), (99, 9900)");

            // Unfiltered RIGHT JOIN and FULL JOIN after direct scalar-count CROSS JOIN LATERAL
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k) sub
                    RIGHT JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\t2\t1000
                            """);

            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k) sub
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\t2\t1000
                            2\t0\tnull
                            3\t1\tnull
                            """);

            // Filtering cnt = 0 and cnt IS NULL above outer FULL JOIN
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k) sub
                    FULL JOIN r2 ON o.k = r2.k
                    WHERE sub.cnt = 0
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            2\t0\tnull
                            """);

            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k) sub
                    FULL JOIN r2 ON o.k = r2.k
                    WHERE sub.cnt IS NULL
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            """);

            // Outer-ref expression inside count template (count() + o.k) before outer FULL JOIN
            assertQuery("""
                    SELECT o.k, sub.val, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() + o.k AS val FROM r WHERE r.k = o.k) sub
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tval\tr2v
                            null\tnull\t9900
                            1\t3\t1000
                            2\t2\tnull
                            3\t4\tnull
                            """);

            // LEFT JOIN LATERAL with non-trivial ON condition before outer FULL JOIN
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    LEFT JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k) sub ON o.k = 1
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\t2\t1000
                            2\tnull\tnull
                            3\tnull\tnull
                            """);

            // LEFT JOIN LATERAL with lifted non-total count filter (WHERE cnt = 0) before outer FULL JOIN
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT cnt FROM (SELECT count() AS cnt FROM r WHERE r.k = o.k) WHERE cnt = 0
                    ) sub ON true
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\tnull\t1000
                            2\t0\tnull
                            3\tnull\tnull
                            """);

            // Non-equality correlation (r.k < o.k) before outer FULL JOIN (shared DISTINCT o cursor)
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k < o.k) sub
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\t0\t1000
                            2\t2\tnull
                            3\t2\tnull
                            """);

            // Per-side push body inside LEFT JOIN LATERAL before outer FULL JOIN
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT count() AS cnt
                        FROM l
                        JOIN (SELECT k FROM r WHERE r.k = o.k) s ON s.k = l.k
                    ) sub ON true
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\t2\t1000
                            2\t0\tnull
                            3\t0\tnull
                            """);

            // Runtime LIMIT :m on CROSS JOIN LATERAL and LEFT JOIN LATERAL before outer FULL JOIN
            bindVariableService.setLong("m", 1);
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT :m) sub
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\t2\t1000
                            2\t0\tnull
                            3\t1\tnull
                            """);

            bindVariableService.setLong("m", 0);
            // When :m = 0 short-circuits the wrapper before either vectorized GroupBy executes,
            // both factories retain their constructor-allocated Rosti tables (2 * 32.1 KiB > 64 KiB)
            // until factory close; outer assertMemoryLeak() still verifies zero leak on close.
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT :m) sub
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .noMemoryUsageCheck()
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t1000
                            null\tnull\t9900
                            """);

            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    LEFT JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT :m) sub ON true
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .noMemoryUsageCheck()
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\tnull\t1000
                            2\tnull\tnull
                            3\tnull\tnull
                            """);

            // Runtime LIMIT :m combined with lifted WHERE cnt = 0 before outer FULL JOIN
            bindVariableService.setLong("m", 1);
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT cnt FROM (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT :m) WHERE cnt = 0
                    ) sub ON true
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\tnull\t1000
                            2\t0\tnull
                            3\tnull\tnull
                            """);

            bindVariableService.setLong("m", 0);
            assertQuery("""
                    SELECT o.k, sub.cnt, r2.r2v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT cnt FROM (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT :m) WHERE cnt = 0
                    ) sub ON true
                    FULL JOIN r2 ON o.k = r2.k
                    ORDER BY o.k, r2.r2v
                    """)
                    .noMemoryUsageCheck()
                    .returns("""
                            k\tcnt\tr2v
                            null\tnull\t9900
                            1\tnull\t1000
                            2\tnull\tnull
                            3\tnull\tnull
                            """);

            // Multiple outer correlation columns before outer FULL JOIN
            execute("CREATE TABLE om (k1 INT, k2 INT)");
            execute("INSERT INTO om VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE rm (k1 INT, k2 INT)");
            execute("INSERT INTO rm VALUES (1, 10), (1, 10)");
            assertQuery("""
                    SELECT om.k1, om.k2, sub.cnt, r2.r2v
                    FROM om
                    CROSS JOIN LATERAL (
                        SELECT count() AS cnt FROM rm WHERE rm.k1 = om.k1 AND rm.k2 = om.k2
                    ) sub
                    FULL JOIN r2 ON om.k1 = r2.k
                    ORDER BY om.k1, r2.r2v
                    """)
                    .returns("""
                            k1\tk2\tcnt\tr2v
                            null\tnull\tnull\t9900
                            1\t10\t2\t1000
                            2\t20\t0\tnull
                            """);

            // Regression guard: direct scalar-count LATERAL with no subsequent RIGHT/FULL join keeps
            // Pass 3 outer-ref elimination (single scan of o, Hash Left Outer Join Light, no Shared)
            assertQuery("""
                    SELECT o.k, sub.cnt
                    FROM o
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM r WHERE r.k = o.k) sub
                    ORDER BY o.k
                    """)
                    .withPlanContaining("Hash Left Outer Join Light")
                    .withPlanNotContaining("(Shared)")
                    .withBatchPlanContaining("Hash Left Join")
                    .withBatchPlanNotContaining("Shared Result", "Shared Read")
                    .returns("""
                            k\tcnt
                            1\t2
                            2\t0
                            3\t1
                            """);
        });
    }

    @Test
    public void testOuterWhereBeforeRightAndFullJoinAfterLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r1_orders (id INT, desk SYMBOL, status SYMBOL)");
            execute("INSERT INTO r1_orders VALUES (1, 'd1', 'open'), (2, 'd2', 'cancelled'), (3, 'd3', 'open')");
            execute("CREATE TABLE r1_fills (order_id INT, qty INT)");
            execute("INSERT INTO r1_fills VALUES (1, 10), (1, 20), (3, 5)");
            execute("CREATE TABLE r1_desks (desk SYMBOL)");
            execute("INSERT INTO r1_desks VALUES ('d1'), ('d2'), ('d4')");

            // The cancelled order 2 matches desk d2, so the WHERE drops d2. NULL != 'cancelled' is true,
            // so the WHERE keeps the row that the RIGHT JOIN NULL-extends for desk d4.
            final String rightJoinNotCancelled = """
                    SELECT o.id, t.n, r.desk
                    FROM r1_orders o
                    JOIN LATERAL (SELECT count(*) n FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    RIGHT JOIN r1_desks r ON r.desk = o.desk
                    WHERE o.status != %s
                    ORDER BY r.desk
                    """;
            assertQuery(rightJoinNotCancelled.formatted("'cancelled'"))
                    .returns("""
                            id\tn\tdesk
                            1\t2\td1
                            null\tnull\td4
                            """);

            bindVariableService.clear();
            bindVariableService.setStr("s", "cancelled");
            assertQuery(rightJoinNotCancelled.formatted(":s"))
                    .returns("""
                            id\tn\tdesk
                            1\t2\td1
                            null\tnull\td4
                            """);

            assertQuery("""
                    SELECT o.id, t.n, r.desk
                    FROM r1_orders o
                    JOIN LATERAL (SELECT count(*) n FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    RIGHT JOIN r1_desks r ON r.desk = o.desk
                    WHERE o.id IS NULL
                    ORDER BY r.desk
                    """)
                    .returns("""
                            id\tn\tdesk
                            null\tnull\td4
                            """);

            assertQuery("""
                    SELECT count(*)
                    FROM r1_orders o
                    JOIN LATERAL (SELECT count(*) n FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    RIGHT JOIN r1_desks r ON r.desk = o.desk
                    WHERE o.id IS NULL
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);

            assertQuery("""
                    SELECT o.id, t.n, r.desk
                    FROM r1_orders o
                    JOIN LATERAL (SELECT count(*) n FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    FULL JOIN r1_desks r ON r.desk = o.desk
                    WHERE o.status != 'cancelled'
                    ORDER BY o.id, r.desk
                    """)
                    .returns("""
                            id\tn\tdesk
                            null\tnull\td4
                            1\t2\td1
                            3\t1\t
                            """);

            // The RIGHT JOIN reads the count of the cancelled order 2, which is 0 and matches desk d2
            assertQuery("""
                    SELECT o.id, t.n, r.desk
                    FROM r1_orders o
                    LEFT JOIN LATERAL (SELECT count(*) n FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    RIGHT JOIN r1_desks r ON r.desk = o.desk AND t.n = 0
                    WHERE o.status != 'cancelled'
                    ORDER BY r.desk
                    """)
                    .returns("""
                            id\tn\tdesk
                            null\tnull\td1
                            null\tnull\td4
                            """);

            // A NULL-rejecting filter drops the NULL-extended rows, so it still filters the outer rows early
            assertQuery("""
                    SELECT o.id, t.n, r.desk
                    FROM r1_orders o
                    JOIN LATERAL (SELECT count(*) n FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    RIGHT JOIN r1_desks r ON r.desk = o.desk
                    WHERE o.status = 'open'
                    ORDER BY r.desk
                    """)
                    .returns("""
                            id\tn\tdesk
                            1\t2\td1
                            """);

            assertQuery("""
                    SELECT o.id, t.n
                    FROM r1_orders o
                    JOIN LATERAL (SELECT count(*) n FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    WHERE o.status != 'cancelled'
                    ORDER BY o.id
                    """)
                    .returns("""
                            id\tn
                            1\t2
                            3\t1
                            """);

            execute("INSERT INTO r1_fills VALUES (2, 7)");
            assertQuery("""
                    SELECT o.id, t.qty, r.desk
                    FROM r1_orders o
                    JOIN LATERAL (SELECT qty FROM r1_fills f WHERE f.order_id = o.id) t ON true
                    RIGHT JOIN r1_desks r ON r.desk = o.desk
                    WHERE o.status != 'cancelled'
                    ORDER BY r.desk, t.qty
                    """)
                    .returns("""
                            id\tqty\tdesk
                            1\t10\td1
                            1\t20\td1
                            null\tnull\td4
                            """);
        });
    }

    @Test
    public void testScalarCountBranchBeforeRightAndFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");
            execute("CREATE TABLE l (k INT, lv INT)");
            execute("INSERT INTO l VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE r (k INT, rv INT)");
            execute("INSERT INTO r VALUES (1, 100), (1, 100), (3, 300)");
            execute("CREATE TABLE r2 (k INT, r2v INT)");
            execute("INSERT INTO r2 VALUES (1, 1000), (99, 9900)");

            // Unfiltered RIGHT JOIN: matched empty-r row gets 0, unmatched right rows preserve NULL
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\t10\t2\t1000
                            1\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\tnull\tnull\t9900
                            """);

            // Outer WHERE sub.cnt = 0 and sub.cnt IS NULL on RIGHT JOIN
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    WHERE sub.cnt = 0
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            2\t10\t0\t1000
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    WHERE sub.cnt IS NULL
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t9900
                            2\tnull\tnull\t9900
                            3\tnull\tnull\t9900
                            """);

            // Inner WHERE s.cnt = 0 and s.cnt IS NULL inside LATERAL body
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                        WHERE s.cnt = 0
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            2\t10\t0\t1000
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                        WHERE s.cnt IS NULL
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t9900
                            2\tnull\tnull\t9900
                            3\tnull\tnull\t9900
                            """);

            // Unfiltered FULL JOIN, WHERE sub.cnt = 0 (with and without empty-r rows), WHERE sub.cnt IS NULL
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        FULL JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t9900
                            1\t10\t2\t1000
                            1\t20\t2\tnull
                            2\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\t20\t0\tnull
                            3\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\t20\t1\tnull
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        FULL JOIN r2 ON l.k = r2.k
                    ) sub
                    WHERE sub.cnt = 0
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            2\t10\t0\t1000
                            2\t20\t0\tnull
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM (SELECT k FROM o WHERE k <> 2) o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        FULL JOIN r2 ON l.k = r2.k
                    ) sub
                    WHERE sub.cnt = 0
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        FULL JOIN r2 ON l.k = r2.k
                    ) sub
                    WHERE sub.cnt IS NULL
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t9900
                            2\tnull\tnull\t9900
                            3\tnull\tnull\t9900
                            """);

            // count_distinct() + RIGHT JOIN and FULL JOIN
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count_distinct(r.rv) AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\t10\t1\t1000
                            1\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\tnull\tnull\t9900
                            """);

            // LEFT JOIN LATERAL + RIGHT JOIN and JOIN ... ON true + FULL JOIN
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub ON true
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\t10\t2\t1000
                            1\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\tnull\tnull\t9900
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s ON true
                        FULL JOIN r2 ON l.k = r2.k
                    ) sub ON true
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t9900
                            1\t10\t2\t1000
                            1\t20\t2\tnull
                            2\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\t20\t0\tnull
                            3\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\t20\t1\tnull
                            """);

            // RIGHT JOIN and FULL JOIN ON clauses reading s.cnt = 0 must see coalesced 0
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k AND s.cnt = 0
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\tnull\tnull\t9900
                            3\tnull\tnull\t1000
                            3\tnull\tnull\t9900
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        FULL JOIN r2 ON l.k = r2.k AND s.cnt = 0
                    ) sub
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t9900
                            1\t10\t2\tnull
                            1\t20\t2\tnull
                            2\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\t20\t0\tnull
                            3\tnull\tnull\t1000
                            3\tnull\tnull\t9900
                            3\t10\t1\tnull
                            3\t20\t1\tnull
                            """);

            // Two scalar-count branches straddling RIGHT JOIN: s1 becomes NULL, s2 stays 0
            assertQuery("""
                    SELECT o.k, sub.lv, sub.c1, sub.r2v, sub.c2
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s1.cnt AS c1, r2.r2v, s2.cnt AS c2
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s1
                        RIGHT JOIN r2 ON l.k = r2.k
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s2
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tc1\tr2v\tc2
                            1\t10\t2\t1000\t2
                            1\tnull\tnull\t9900\t2
                            2\t10\t0\t1000\t0
                            2\tnull\tnull\t9900\t0
                            3\t10\t1\t1000\t1
                            3\tnull\tnull\t9900\t1
                            """);

            // Control: RIGHT JOIN before scalar-count subquery keeps 0 on unmatched right rows
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        RIGHT JOIN r2 ON l.k = r2.k
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\t10\t2\t1000
                            1\tnull\t2\t9900
                            2\t10\t0\t1000
                            2\tnull\t0\t9900
                            3\t10\t1\t1000
                            3\tnull\t1\t9900
                            """);
        });
    }

    @Test
    public void testScalarCountBranchBeforeRightFullJoinExpressionsAndEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");
            execute("CREATE TABLE l (k INT, lv INT)");
            execute("INSERT INTO l VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE r (k INT, rv INT)");
            execute("INSERT INTO r VALUES (1, 100), (1, 100), (3, 300)");
            execute("CREATE TABLE r2 (k INT, r2v INT)");
            execute("INSERT INTO r2 VALUES (1, 1000), (99, 9900)");

            // Outer-ref expression inside count template (count() + o.k) and multi-layer count() + 1
            assertQuery("""
                    SELECT o.k, sub.lv, sub.val, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.val, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() + o.k AS val FROM r WHERE r.k = o.k) s
                        FULL JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tval\tr2v
                            1\tnull\tnull\t9900
                            1\t10\t3\t1000
                            1\t20\t3\tnull
                            2\tnull\tnull\t9900
                            2\t10\t2\t1000
                            2\t20\t2\tnull
                            3\tnull\tnull\t9900
                            3\t10\t4\t1000
                            3\t20\t4\tnull
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.c, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.c, r2.r2v
                        FROM l
                        CROSS JOIN (
                            SELECT cnt + 1 AS c
                            FROM (SELECT count() AS cnt FROM r WHERE r.k = o.k)
                        ) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tc\tr2v
                            1\t10\t3\t1000
                            1\tnull\tnull\t9900
                            2\t10\t1\t1000
                            2\tnull\tnull\t9900
                            3\t10\t2\t1000
                            3\tnull\tnull\t9900
                            """);

            // Wildcard s.* with mixed non-count and count aggregates (no hidden tag/marker leak)
            assertQuery("""
                    SELECT o.k, sub.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.*, r2.r2v
                        FROM l
                        CROSS JOIN (
                            SELECT min(r.rv) AS mn, count(*) AS cnt, count(r.rv) AS cnt_v
                            FROM r
                            WHERE r.k = o.k
                        ) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tmn\tcnt\tcnt_v\tr2v
                            1\t10\t100\t2\t2\t1000
                            1\tnull\tnull\tnull\tnull\t9900
                            2\t10\tnull\t0\t0\t1000
                            2\tnull\tnull\tnull\tnull\t9900
                            3\t10\t300\t1\t1\t1000
                            3\tnull\tnull\tnull\tnull\t9900
                            """);

            // LEFT JOIN with non-trivial ON on s itself before FULL JOIN r2
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        LEFT JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s ON l.k = 1
                        FULL JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.lv, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t9900
                            1\t10\t2\t1000
                            1\t20\tnull\tnull
                            2\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\t20\tnull\tnull
                            3\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\t20\tnull\tnull
                            """);

            // Direct FULL JOIN onto scalar-count subquery
            execute("CREATE TABLE l_long (k LONG, lv INT)");
            execute("INSERT INTO l_long VALUES (0, 0), (1, 10)");
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l_long.lv, s.cnt
                        FROM l_long
                        FULL JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s ON l_long.k = s.cnt
                    ) sub
                    ORDER BY o.k, sub.lv, sub.cnt
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt
                            1\tnull\t2
                            1\t0\tnull
                            1\t10\tnull
                            2\t0\t0
                            2\t10\tnull
                            3\t0\tnull
                            3\t10\t1
                            """);

            // Non-equality correlation inside s (r.k < o.k) before RIGHT JOIN
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k < o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\t10\t0\t1000
                            1\tnull\tnull\t9900
                            2\t10\t2\t1000
                            2\tnull\tnull\t9900
                            3\t10\t2\t1000
                            3\tnull\tnull\t9900
                            """);

            // Correlated RIGHT JOIN after scalar-count branch (bypasses canPerSidePush for both CROSS and LEFT)
            execute("CREATE TABLE r2_c (k INT, r2v INT)");
            execute("INSERT INTO r2_c VALUES (1, 1000), (2, 2000), (99, 9900)");
            final String expectedCorrelatedRight = """
                    k\tlv\tcnt\tr2v
                    1\t10\t2\t1000
                    1\t20\t2\t2000
                    1\tnull\tnull\t9900
                    2\t20\t0\t2000
                    2\tnull\tnull\t9900
                    3\tnull\tnull\t9900
                    """;
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, rr.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN (SELECT k, r2v FROM r2_c WHERE r2_c.k >= o.k) rr ON l.k = rr.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns(expectedCorrelatedRight);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT l.lv, s.cnt, rr.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN (SELECT k, r2v FROM r2_c WHERE r2_c.k >= o.k) rr ON l.k = rr.k
                    ) sub ON true
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .returns(expectedCorrelatedRight);

            // Runtime LIMIT :m (:m = 1 and :m = 0), compile-time LIMIT 0, and rejected LIMIT o.k
            final String limitQuery = """
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT :m) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """;
            bindVariableService.setLong("m", 1);
            assertQuery(limitQuery)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\t10\t2\t1000
                            1\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\tnull\tnull\t9900
                            """);

            bindVariableService.setLong("m", 0);
            final String allUnmatchedRight = """
                    k\tlv\tcnt\tr2v
                    1\tnull\tnull\t1000
                    1\tnull\tnull\t9900
                    2\tnull\tnull\t1000
                    2\tnull\tnull\t9900
                    3\tnull\tnull\t1000
                    3\tnull\tnull\t9900
                    """;
            assertQuery(limitQuery)
                    .expectSize()
                    .returns(allUnmatchedRight);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT 0) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns(allUnmatchedRight);

            // LIMIT that names an outer column: the count row is there when the limit lets it through
            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k LIMIT o.k - 1) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\tnull\tnull\t9900
                            3\t10\t1\t1000
                            3\tnull\tnull\t9900
                            """);

            // Empty tables (o empty, l empty, r empty) and NULL outer key
            execute("CREATE TABLE o_empty (k INT)");
            execute("CREATE TABLE l_empty (k INT, lv INT)");
            execute("CREATE TABLE r_empty (k INT, rv INT)");
            execute("CREATE TABLE o_null (k INT)");
            execute("INSERT INTO o_null VALUES (1), (NULL)");

            assertQuery("""
                    SELECT o_empty.k, sub.lv, sub.cnt, sub.r2v
                    FROM o_empty
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o_empty.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    """)
                    .noRandomAccess()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            """);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l_empty.lv, s.cnt, r2.r2v
                        FROM l_empty
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o.k) s
                        RIGHT JOIN r2 ON l_empty.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v
                    """)
                    .expectSize()
                    .returns(allUnmatchedRight);

            assertQuery("""
                    SELECT o.k, sub.lv, sub.cnt, sub.r2v
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r_empty WHERE r_empty.k = o.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            1\t10\t0\t1000
                            1\tnull\tnull\t9900
                            2\t10\t0\t1000
                            2\tnull\tnull\t9900
                            3\t10\t0\t1000
                            3\tnull\tnull\t9900
                            """);

            assertQuery("""
                    SELECT o_null.k, sub.lv, sub.cnt, sub.r2v
                    FROM o_null
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (SELECT count() AS cnt FROM r WHERE r.k = o_null.k) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY o_null.k, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k\tlv\tcnt\tr2v
                            null\t10\t0\t1000
                            null\tnull\tnull\t9900
                            1\t10\t2\t1000
                            1\tnull\tnull\t9900
                            """);

            // Multiple outer correlation columns inside scalar-count branch before RIGHT JOIN
            execute("CREATE TABLE om2 (k1 INT, k2 INT)");
            execute("INSERT INTO om2 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE rm2 (k1 INT, k2 INT)");
            execute("INSERT INTO rm2 VALUES (1, 10), (1, 10)");
            assertQuery("""
                    SELECT om2.k1, om2.k2, sub.lv, sub.cnt, sub.r2v
                    FROM om2
                    CROSS JOIN LATERAL (
                        SELECT l.lv, s.cnt, r2.r2v
                        FROM l
                        CROSS JOIN (
                            SELECT count() AS cnt FROM rm2 WHERE rm2.k1 = om2.k1 AND rm2.k2 = om2.k2
                        ) s
                        RIGHT JOIN r2 ON l.k = r2.k
                    ) sub
                    ORDER BY om2.k1, sub.r2v, sub.lv
                    """)
                    .expectSize()
                    .returns("""
                            k1\tk2\tlv\tcnt\tr2v
                            1\t10\t10\t2\t1000
                            1\t10\tnull\tnull\t9900
                            2\t20\t10\t0\t1000
                            2\t20\tnull\tnull\t9900
                            """);

            // Two-level nested LATERAL with dual-depth correlation inside scalar-count branch before RIGHT JOIN
            execute("CREATE TABLE o1 (k INT)");
            execute("INSERT INTO o1 VALUES (1), (2)");
            execute("CREATE TABLE o2 (k INT)");
            execute("INSERT INTO o2 VALUES (1), (2)");
            execute("CREATE TABLE r_nested (k1 INT, k2 INT)");
            execute("INSERT INTO r_nested VALUES (1, 1)");
            assertQuery("""
                    SELECT o1.k AS k1, mid.k2, mid.lv, mid.cnt, mid.r2v
                    FROM o1
                    CROSS JOIN LATERAL (
                        SELECT o2.k AS k2, inner_sub.lv, inner_sub.cnt, inner_sub.r2v
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT l.lv, s.cnt, r2.r2v
                            FROM l
                            CROSS JOIN (SELECT count() AS cnt FROM r_nested WHERE k1 = o1.k AND k2 = o2.k) s
                            RIGHT JOIN r2 ON l.k = r2.k
                        ) inner_sub
                    ) mid
                    ORDER BY k1, mid.k2, mid.r2v, mid.lv
                    """)
                    .expectSize()
                    .returns("""
                            k1\tk2\tlv\tcnt\tr2v
                            1\t1\t10\t1\t1000
                            1\t1\tnull\tnull\t9900
                            1\t2\t10\t0\t1000
                            1\t2\tnull\tnull\t9900
                            2\t1\t10\t0\t1000
                            2\t1\tnull\tnull\t9900
                            2\t2\t10\t0\t1000
                            2\t2\tnull\tnull\t9900
                            """);
        });
    }

    @Test
    public void testScalarAggregateFromSubQueryEdgeCasesAndTemporalJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, n INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 1), (3, 1), (NULL, 1)");
            execute("CREATE TABLE t1 (id INT, v INT)");
            execute("INSERT INTO t1 VALUES (1, 10)");
            execute("CREATE TABLE t2 (id INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (2, 200), (3, 300)");
            execute("CREATE TABLE r (k LONG, rv INT)");
            execute("INSERT INTO r VALUES (0L, 1000), (1L, 2000), (9L, 9000)");

            // Scalar-aggregate FROM sub-query RIGHT JOIN plain table: c1 = 0 matches r.k = 0, unmatched r keeps c1 = NULL
            assertQuery("""
                    SELECT o.id, l.c1, l.rv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT s1.c1, r.rv
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN r ON r.k = s1.c1
                    ) l
                    ORDER BY o.id, l.c1, l.rv
                    """)
                    .expectSize()
                    .returns("""
                            id\tc1\trv
                            null\tnull\t2000
                            null\tnull\t9000
                            null\t0\t1000
                            1\tnull\t1000
                            1\tnull\t9000
                            1\t1\t2000
                            2\tnull\t2000
                            2\tnull\t9000
                            2\t0\t1000
                            3\tnull\t2000
                            3\tnull\t9000
                            3\t0\t1000
                            """);

            // Unaliased scalar-aggregate FROM sub-query with SELECT * and FULL JOIN
            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o.id)
                        FULL JOIN (SELECT count() AS c2 FROM t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.c2
                    """)
                    .returns("""
                            id\tc1\tc2
                            null\t0\t0
                            1\t1\t1
                            2\t0\t1
                            3\t0\t1
                            """);

            // Chained CROSS/INNER JOIN over scalar-aggregate FROM sub-query before RIGHT JOIN
            assertQuery("""
                    SELECT o.id, l.c1, l.c2, l.rv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT s1.c1, s2.c2, r.rv
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o.id) s1
                        CROSS JOIN (SELECT count() AS c2 FROM t2 WHERE t2.id = o.id) s2
                        RIGHT JOIN r ON r.k = s1.c1
                    ) l
                    ORDER BY o.id, l.c1, l.c2, l.rv
                    """)
                    .expectSize()
                    .returns("""
                            id\tc1\tc2\trv
                            null\tnull\tnull\t2000
                            null\tnull\tnull\t9000
                            null\t0\t0\t1000
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t9000
                            1\t1\t1\t2000
                            2\tnull\tnull\t2000
                            2\tnull\tnull\t9000
                            2\t0\t1\t1000
                            3\tnull\tnull\t2000
                            3\tnull\tnull\t9000
                            3\t0\t1\t1000
                            """);

            assertQuery("""
                    SELECT o.id, l.c1, l.c2, l.rv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT s1.c1, s2.c2, r.rv
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o.id) s1
                        INNER JOIN (SELECT count() AS c2 FROM t2 WHERE t2.id = o.id) s2 ON s1.c1 = s2.c2
                        RIGHT JOIN r ON r.k = s1.c1
                    ) l
                    ORDER BY o.id, l.c1, l.c2, l.rv
                    """)
                    .expectSize()
                    .returns("""
                            id\tc1\tc2\trv
                            null\tnull\tnull\t2000
                            null\tnull\tnull\t9000
                            null\t0\t0\t1000
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t9000
                            1\t1\t1\t2000
                            2\tnull\tnull\t1000
                            2\tnull\tnull\t2000
                            2\tnull\tnull\t9000
                            3\tnull\tnull\t1000
                            3\tnull\tnull\t2000
                            3\tnull\tnull\t9000
                            """);

            // Chained FULL JOINs over scalar-aggregate FROM sub-query
            assertQuery("""
                    SELECT o.id, l.c1, l.c2, l.rv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT s1.c1, s2.c2, r.rv
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o.id) s1
                        FULL JOIN (SELECT count() AS c2 FROM t2 WHERE t2.id = o.id) s2 ON s1.c1 = s2.c2
                        FULL JOIN r ON r.k = s2.c2
                    ) l
                    ORDER BY o.id, l.c1, l.c2, l.rv
                    """)
                    .expectSize()
                    .returns("""
                            id\tc1\tc2\trv
                            null\tnull\tnull\t2000
                            null\tnull\tnull\t9000
                            null\t0\t0\t1000
                            1\tnull\tnull\t1000
                            1\tnull\tnull\t9000
                            1\t1\t1\t2000
                            2\tnull\tnull\t1000
                            2\tnull\tnull\t9000
                            2\tnull\t1\t2000
                            2\t0\tnull\tnull
                            3\tnull\tnull\t1000
                            3\tnull\tnull\t9000
                            3\tnull\t1\t2000
                            3\t0\tnull\tnull
                            """);

            // Scalar-aggregate FROM sub-query with LIMIT 0 drops its row while RIGHT JOIN preserves s2
            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT s1.c1, s2.c2
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o.id LIMIT 0) s1
                        RIGHT JOIN (SELECT count() AS c2 FROM t2 WHERE t2.id = o.id) s2 ON true
                    ) l
                    ORDER BY o.id, l.c1, l.c2
                    """)
                    .expectSize()
                    .returns("""
                            id\tc1\tc2
                            null\tnull\t0
                            1\tnull\t1
                            2\tnull\t1
                            3\tnull\t1
                            """);

            // Two-level nested LATERAL with dual-depth correlated scalar-aggregate FROM sub-query and RIGHT JOIN
            execute("CREATE TABLE o1 (id1 INT)");
            execute("INSERT INTO o1 VALUES (1), (2)");
            execute("CREATE TABLE o2 (id2 INT)");
            execute("INSERT INTO o2 VALUES (10), (20)");
            execute("CREATE TABLE tn1 (a INT, b INT)");
            execute("INSERT INTO tn1 VALUES (1, 10), (1, 10)");
            execute("CREATE TABLE tn2 (a INT, b INT)");
            execute("INSERT INTO tn2 VALUES (1, 10), (1, 10), (1, 20)");
            assertQuery("""
                    SELECT o1.id1, l1.id2, l1.c1, l1.c2
                    FROM o1
                    CROSS JOIN LATERAL (
                        SELECT o2.id2, l2.c1, l2.c2
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT s1.c1, s2.c2
                            FROM (SELECT count() AS c1 FROM tn1 WHERE tn1.a = o1.id1 AND tn1.b = o2.id2) s1
                            RIGHT JOIN (SELECT count() AS c2 FROM tn2 WHERE tn2.a = o1.id1 AND tn2.b = o2.id2) s2 ON s1.c1 = s2.c2
                        ) l2
                    ) l1
                    ORDER BY o1.id1, l1.id2, l1.c1, l1.c2
                    """)
                    .expectSize()
                    .returns("""
                            id1\tid2\tc1\tc2
                            1\t10\t2\t2
                            1\t20\tnull\t1
                            2\t10\t0\t0
                            2\t20\t0\t0
                            """);

            // Correlated ASOF JOIN ahead of a RIGHT/FULL JOIN with a scalar aggregate
            execute("CREATE TABLE o_sp (k INT)");
            execute("INSERT INTO o_sp VALUES (1), (2)");
            execute("CREATE TABLE ts_a (ts TIMESTAMP, x LONG, k INT) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO ts_a VALUES
                    ('2025-01-01T00:00:00.000000Z', 0, 1),
                    ('2025-01-01T00:00:00.000000Z', 0, 2),
                    ('2025-01-01T00:01:00.000000Z', 2, 1),
                    ('2025-01-01T00:01:00.000000Z', 5, 2),
                    ('2025-01-01T00:02:00.000000Z', 5, 1)
                    """);
            execute("CREATE TABLE ts_s (ts TIMESTAMP, y LONG) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO ts_s VALUES
                    ('2025-01-01T00:00:00.000000Z', 100),
                    ('2025-01-01T00:01:00.000000Z', 200)
                    """);
            execute("CREATE TABLE b_sp (k INT, v LONG)");
            execute("INSERT INTO b_sp VALUES (1, 10), (1, 20), (99, 99)");

            assertQuery("""
                    SELECT o_sp.k, lat.x, lat.y, lat.cnt
                    FROM o_sp
                    LEFT JOIN LATERAL (
                        SELECT a.x, s.y, s2.cnt
                        FROM (SELECT ts, x FROM ts_a WHERE ts_a.k = o_sp.k) a
                        ASOF JOIN ts_s s
                        FULL JOIN (SELECT count(*) AS cnt FROM b_sp WHERE b_sp.k = o_sp.k) s2 ON a.x = s2.cnt
                    ) lat ON true
                    ORDER BY o_sp.k, lat.x, lat.y, lat.cnt
                    """)
                    .returns("""
                            k\tx\ty\tcnt
                            1\t0\t100\tnull
                            1\t2\t200\t2
                            1\t5\t200\tnull
                            2\t0\t100\t0
                            2\t5\t200\tnull
                            """);

            assertQuery("""
                    SELECT o_sp.k, lat.x, lat.y, lat.cnt
                    FROM o_sp
                    CROSS JOIN LATERAL (
                        SELECT a.x, s.y, s2.cnt
                        FROM (SELECT ts, x FROM ts_a WHERE ts_a.k = o_sp.k) a
                        ASOF JOIN ts_s s
                        RIGHT JOIN (SELECT count(*) AS cnt FROM b_sp WHERE b_sp.k = o_sp.k) s2 ON s2.cnt = a.x
                    ) lat
                    ORDER BY o_sp.k, lat.x, lat.y, lat.cnt
                    """)
                    .expectSize()
                    .returns("""
                            k\tx\ty\tcnt
                            1\t2\t200\t2
                            2\t0\t100\t0
                            """);

            // Correlated SPLICE JOIN ahead of a RIGHT/FULL JOIN with a scalar aggregate: each outer row splices its own ts_a rows
            assertQuery("""
                    SELECT o_sp.k, lat.x, lat.y, lat.cnt
                    FROM o_sp
                    LEFT JOIN LATERAL (
                        SELECT a.x, s.y, s2.cnt
                        FROM (SELECT ts, x FROM ts_a WHERE ts_a.k = o_sp.k) a
                        SPLICE JOIN ts_s s
                        FULL JOIN (SELECT count(*) AS cnt FROM b_sp WHERE b_sp.k = o_sp.k) s2 ON a.x = s2.cnt
                    ) lat ON true
                    ORDER BY o_sp.k, lat.x, lat.y, lat.cnt
                    """)
                    .returns("""
                            k\tx\ty\tcnt
                            1\t0\t100\tnull
                            1\t2\t200\t2
                            1\t5\t200\tnull
                            2\t0\t100\t0
                            2\t5\t200\tnull
                            """);

            assertQuery("""
                    SELECT o_sp.k, lat.x, lat.y, lat.cnt
                    FROM o_sp
                    CROSS JOIN LATERAL (
                        SELECT a.x, s.y, s2.cnt
                        FROM (SELECT ts, x FROM ts_a WHERE ts_a.k = o_sp.k) a
                        SPLICE JOIN ts_s s
                        RIGHT JOIN (SELECT count(*) AS cnt FROM b_sp WHERE b_sp.k = o_sp.k) s2 ON s2.cnt = a.x
                    ) lat
                    ORDER BY o_sp.k, lat.x, lat.y, lat.cnt
                    """)
                    .expectSize()
                    .returns("""
                            k\tx\ty\tcnt
                            1\t2\t200\t2
                            2\t0\t100\t0
                            """);

            // LIMIT that names an outer column, over the scalar count
            execute("CREATE TABLE o_lim (id INT, n INT)");
            execute("INSERT INTO o_lim VALUES (1, 1), (2, 1), (1, 0)");
            assertQuery("""
                    SELECT o_lim.id, o_lim.n, l.c1, l.rv
                    FROM o_lim
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, r.rv
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o_lim.id LIMIT o_lim.n) s1
                        RIGHT JOIN r ON true
                    ) l ON true
                    ORDER BY o_lim.id, o_lim.n, l.rv
                    """)
                    .returns("""
                            id\tn\tc1\trv
                            1\t0\tnull\t1000
                            1\t0\tnull\t2000
                            1\t0\tnull\t9000
                            1\t1\t1\t1000
                            1\t1\t1\t2000
                            1\t1\t1\t9000
                            2\t1\t0\t1000
                            2\t1\t0\t2000
                            2\t1\t0\t9000
                            """);
            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.c2
                        FROM (SELECT count() AS c1 FROM t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN (SELECT count() AS c2 FROM t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.c2
                    """)
                    .returns("""
                            id\tc1\tc2
                            null\t0\t0
                            1\t1\t1
                            2\t0\t1
                            3\t0\t1
                            """);
        });
    }

    @Test
    public void testScalarAggregateFromSubQueryRightAndFullJoinNullableAndNonNullableTypes() throws Exception {
        assertMemoryLeak(() -> {
            // INT: nullable outer keys with NULL + unmatched keys, inner tables matching only 1 and all 1..3
            execute("CREATE TABLE o_int (id INT)");
            execute("INSERT INTO o_int VALUES (1), (2), (3), (NULL)");
            execute("CREATE TABLE t1_int (id INT, v INT)");
            execute("INSERT INTO t1_int VALUES (1, 10)");
            execute("CREATE TABLE t2_only1 (id INT, v INT)");
            execute("INSERT INTO t2_only1 VALUES (1, 100)");
            execute("CREATE TABLE t2_all (id INT, v INT)");
            execute("INSERT INTO t2_all VALUES (1, 100), (2, 200), (3, 300)");

            // LEFT JOIN LATERAL + RIGHT JOIN (ON true): 4 exact rows, Pass 3 eliminates inner and outer-ref joins
            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o_int o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.c2
                        FROM (SELECT count() AS c1 FROM t1_int t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN (SELECT count() AS c2 FROM t2_only1 t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.c2
                    """)
                    .withPlanContaining("Hash Right Outer Join")
                    .withBatchPlanContaining("Hash Right Join")
                    .returns("""
                            id\tc1\tc2
                            null\t0\t0
                            1\t1\t1
                            2\t0\t0
                            3\t0\t0
                            """);

            // LEFT JOIN LATERAL + FULL JOIN (ON true and non-trivial ON)
            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o_int o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.c2
                        FROM (SELECT count() AS c1 FROM t1_int t1 WHERE t1.id = o.id) s1
                        FULL JOIN (SELECT count() AS c2 FROM t2_only1 t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.c2
                    """)
                    .returns("""
                            id\tc1\tc2
                            null\t0\t0
                            1\t1\t1
                            2\t0\t0
                            3\t0\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o_int o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.c2
                        FROM (SELECT count() AS c1 FROM t1_int t1 WHERE t1.id = o.id) s1
                        FULL JOIN (SELECT count() AS c2 FROM t2_all t2 WHERE t2.id = o.id) s2 ON s1.c1 = s2.c2
                    ) l ON true
                    ORDER BY o.id, l.c1, l.c2
                    """)
                    .returns("""
                            id\tc1\tc2
                            null\t0\t0
                            1\t1\t1
                            2\tnull\t1
                            2\t0\tnull
                            3\tnull\t1
                            3\t0\tnull
                            """);

            // CROSS JOIN LATERAL + RIGHT/FULL JOIN with sum(v) and count() + coalesce(o.id, -1): no leakage onto NULL
            assertQuery("""
                    SELECT o.id, l.s1v, l.s2v
                    FROM o_int o
                    CROSS JOIN LATERAL (
                        SELECT s1.v AS s1v, s2.v AS s2v
                        FROM (SELECT sum(v) AS v FROM t1_int t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN (SELECT sum(v) AS v FROM t2_all t2 WHERE t2.id = o.id) s2 ON true
                    ) l
                    ORDER BY o.id, l.s1v, l.s2v
                    """)
                    .expectSize()
                    .returns("""
                            id\ts1v\ts2v
                            null\tnull\tnull
                            1\t10\t100
                            2\tnull\t200
                            3\tnull\t300
                            """);

            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o_int o
                    CROSS JOIN LATERAL (
                        SELECT s1.c1, s2.c2
                        FROM (SELECT count() AS c1 FROM t1_int t1 WHERE t1.id = o.id) s1
                        FULL JOIN (SELECT count() + coalesce(o.id, -1) AS c2 FROM t2_only1 t2 WHERE t2.id = o.id) s2 ON true
                    ) l
                    ORDER BY o.id, l.c1, l.c2
                    """)
                    .expectSize()
                    .returns("""
                            id\tc1\tc2
                            null\t0\t-1
                            1\t1\t2
                            2\t0\t2
                            3\t0\t3
                            """);

            // LONG, VARCHAR, SYMBOL nullable outer keys
            execute("CREATE TABLE o_long (id LONG)");
            execute("INSERT INTO o_long VALUES (1L), (2L), (3L), (NULL)");
            execute("CREATE TABLE t1_long (id LONG, v INT)");
            execute("INSERT INTO t1_long VALUES (1L, 10)");
            execute("CREATE TABLE t2_long (id LONG, v INT)");
            execute("INSERT INTO t2_long VALUES (1L, 100), (2L, 200), (3L, 300)");
            assertQuery("""
                    SELECT o.id, l.c1, l.s2v
                    FROM o_long o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.s2v
                        FROM (SELECT count() AS c1 FROM t1_long t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN (SELECT sum(v) AS s2v FROM t2_long t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.s2v
                    """)
                    .returns("""
                            id\tc1\ts2v
                            null\t0\tnull
                            1\t1\t100
                            2\t0\t200
                            3\t0\t300
                            """);

            execute("CREATE TABLE o_vc (id VARCHAR)");
            execute("INSERT INTO o_vc VALUES ('1'), ('2'), ('3'), (NULL)");
            execute("CREATE TABLE t1_vc (id VARCHAR, v INT)");
            execute("INSERT INTO t1_vc VALUES ('1', 10)");
            execute("CREATE TABLE t2_vc (id VARCHAR, v INT)");
            execute("INSERT INTO t2_vc VALUES ('1', 100), ('2', 200), ('3', 300)");
            assertQuery("""
                    SELECT o.id, l.c1, l.s2v
                    FROM o_vc o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.s2v
                        FROM (SELECT count() AS c1 FROM t1_vc t1 WHERE t1.id = o.id) s1
                        FULL JOIN (SELECT sum(v) AS s2v FROM t2_vc t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.s2v
                    """)
                    .returns("""
                            id\tc1\ts2v
                            \t0\tnull
                            1\t1\t100
                            2\t0\t200
                            3\t0\t300
                            """);

            execute("CREATE TABLE o_sym (id SYMBOL)");
            execute("INSERT INTO o_sym VALUES ('1'), ('2'), ('3'), (NULL)");
            execute("CREATE TABLE t1_sym (id SYMBOL, v INT)");
            execute("INSERT INTO t1_sym VALUES ('1', 10)");
            execute("CREATE TABLE t2_sym (id SYMBOL, v INT)");
            execute("INSERT INTO t2_sym VALUES ('1', 100), ('2', 200), ('3', 300)");
            assertQuery("""
                    SELECT o.id, l.c1, l.s2v
                    FROM o_sym o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.s2v
                        FROM (SELECT count() AS c1 FROM t1_sym t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN (SELECT sum(v) AS s2v FROM t2_sym t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.s2v
                    """)
                    .returns("""
                            id\tc1\ts2v
                            \t0\tnull
                            1\t1\t100
                            2\t0\t200
                            3\t0\t300
                            """);

            // Non-nullable BYTE, SHORT, BOOLEAN, CHAR outer keys (0 / false / '\0') with no NULLs in outer table
            execute("CREATE TABLE o_byte (id BYTE)");
            execute("INSERT INTO o_byte VALUES (0::BYTE), (1::BYTE), (2::BYTE), (3::BYTE)");
            execute("CREATE TABLE t1_byte (id BYTE, v INT)");
            execute("INSERT INTO t1_byte VALUES (1::BYTE, 10)");
            execute("CREATE TABLE t2_byte (id BYTE, v INT)");
            execute("INSERT INTO t2_byte VALUES (0::BYTE, 50), (1::BYTE, 100), (2::BYTE, 200), (3::BYTE, 300)");
            assertQuery("""
                    SELECT o.id, l.c1, l.s2v
                    FROM o_byte o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.s2v
                        FROM (SELECT count() AS c1 FROM t1_byte t1 WHERE t1.id = o.id) s1
                        FULL JOIN (SELECT sum(v) AS s2v FROM t2_byte t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.s2v
                    """)
                    .returns("""
                            id\tc1\ts2v
                            0\t0\t50
                            1\t1\t100
                            2\t0\t200
                            3\t0\t300
                            """);

            execute("CREATE TABLE o_short (id SHORT)");
            execute("INSERT INTO o_short VALUES (0::SHORT), (1::SHORT), (2::SHORT), (3::SHORT)");
            execute("CREATE TABLE t1_short (id SHORT, v INT)");
            execute("INSERT INTO t1_short VALUES (1::SHORT, 10)");
            execute("CREATE TABLE t2_short (id SHORT, v INT)");
            execute("INSERT INTO t2_short VALUES (0::SHORT, 50), (1::SHORT, 100), (2::SHORT, 200), (3::SHORT, 300)");
            assertQuery("""
                    SELECT o.id, l.c1, l.s2v
                    FROM o_short o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.s2v
                        FROM (SELECT count() AS c1 FROM t1_short t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN (SELECT sum(v) AS s2v FROM t2_short t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.s2v
                    """)
                    .returns("""
                            id\tc1\ts2v
                            0\t0\t50
                            1\t1\t100
                            2\t0\t200
                            3\t0\t300
                            """);

            execute("CREATE TABLE o_bool (id BOOLEAN)");
            execute("INSERT INTO o_bool VALUES (false), (true)");
            execute("CREATE TABLE t1_bool (id BOOLEAN, v INT)");
            execute("CREATE TABLE t2_bool (id BOOLEAN, v INT)");
            execute("INSERT INTO t2_bool VALUES (false, 50), (true, 100)");
            assertQuery("""
                    SELECT o.id, l.c1, l.s2v
                    FROM o_bool o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.s2v
                        FROM (SELECT count() AS c1 FROM t1_bool t1 WHERE t1.id = o.id) s1
                        FULL JOIN (SELECT sum(v) AS s2v FROM t2_bool t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.s2v
                    """)
                    .returns("""
                            id\tc1\ts2v
                            false\t0\t50
                            true\t0\t100
                            """);

            execute("CREATE TABLE o_char (id CHAR)");
            execute("INSERT INTO o_char VALUES (0::CHAR), ('a'), ('b'), ('c')");
            execute("CREATE TABLE t1_char (id CHAR, v INT)");
            execute("INSERT INTO t1_char VALUES ('a', 10)");
            execute("CREATE TABLE t2_char (id CHAR, v INT)");
            execute("INSERT INTO t2_char VALUES (0::CHAR, 50), ('a', 100), ('b', 200), ('c', 300)");
            assertQuery("""
                    SELECT o.id, l.c1, l.s2v
                    FROM o_char o
                    LEFT JOIN LATERAL (
                        SELECT s1.c1, s2.s2v
                        FROM (SELECT count() AS c1 FROM t1_char t1 WHERE t1.id = o.id) s1
                        RIGHT JOIN (SELECT sum(v) AS s2v FROM t2_char t2 WHERE t2.id = o.id) s2 ON true
                    ) l ON true
                    ORDER BY o.id, l.c1, l.s2v
                    """)
                    .returns("""
                            id\tc1\ts2v
                            \t0\t50
                            a\t1\t100
                            b\t0\t200
                            c\t0\t300
                            """);
        });
    }
}
