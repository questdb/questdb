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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class LateralSetOpWildcardTest extends AbstractCairoTest {

    @Test
    public void testBareStarMixedTypesPreventTypeMismatchAndWidening() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            // uid is STRING, uval is INT: misaligned correlated-first previously threw
            // "join column type mismatch", while reversed widened uval from INT to STRING
            execute("CREATE TABLE tm1 (tk INT, tval STRING)");
            execute("INSERT INTO tm1 VALUES (1, 'a'), (3, 'c')");
            execute("CREATE TABLE um1 (uid STRING, uval INT)");
            execute("INSERT INTO um1 VALUES ('a', 100), ('c', 300)");
            execute("CREATE TABLE t2m1 (tk INT, tval STRING)");
            execute("INSERT INTO t2m1 VALUES (1, 'x'), (91, 'y')");
            execute("CREATE TABLE u2m1 (uid STRING, uval INT)");
            execute("INSERT INTO u2m1 VALUES ('x', 11), ('y', 2)");

            String expectedM1 = """
                    ok\ttk\ttval\tuid\tuval
                    1\t1\ta\ta\t100
                    1\t1\tx\tx\t11
                    1\t91\ty\ty\t2
                    2\t1\tx\tx\t11
                    2\t91\ty\ty\t2
                    3\t1\tx\tx\t11
                    3\t3\tc\tc\t300
                    3\t91\ty\ty\t2
                    """;

            String corrFirstM1 = """
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tm1 JOIN um1 ON tm1.tval = um1.uid WHERE tm1.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2m1 JOIN u2m1 ON t2m1.tval = u2m1.uid
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """;
            assertQuery(corrFirstM1).noLeakCheck().expectSize().returns(expectedM1);
            assertColumnTypes(corrFirstM1, ColumnType.INT, ColumnType.INT, ColumnType.STRING, ColumnType.STRING, ColumnType.INT);

            String reversedM1 = """
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t2m1 JOIN u2m1 ON t2m1.tval = u2m1.uid
                        UNION ALL
                        SELECT * FROM tm1 JOIN um1 ON tm1.tval = um1.uid WHERE tm1.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """;
            assertQuery(reversedM1).noLeakCheck().expectSize().returns(expectedM1);
            assertColumnTypes(reversedM1, ColumnType.INT, ColumnType.INT, ColumnType.STRING, ColumnType.STRING, ColumnType.INT);

            // uid is INT, uval is STRING: misaligned correlated-first previously widened uid
            // from INT to STRING and leaked outer keys into uval; reversed threw type mismatch
            execute("CREATE TABLE tm2 (tk INT, tval INT)");
            execute("INSERT INTO tm2 VALUES (1, 10), (3, 30)");
            execute("CREATE TABLE um2 (uid INT, uval STRING)");
            execute("INSERT INTO um2 VALUES (10, 'u10'), (30, 'u30')");
            execute("CREATE TABLE t2m2 (tk INT, tval INT)");
            execute("INSERT INTO t2m2 VALUES (1, 100), (91, 910)");
            execute("CREATE TABLE u2m2 (uid INT, uval STRING)");
            execute("INSERT INTO u2m2 VALUES (11, 'u11'), (2, 'u2')");

            String expectedM2 = """
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\tu10
                    1\t1\t100\t11\tu11
                    1\t91\t910\t2\tu2
                    2\t1\t100\t11\tu11
                    2\t91\t910\t2\tu2
                    3\t1\t100\t11\tu11
                    3\t3\t30\t30\tu30
                    3\t91\t910\t2\tu2
                    """;

            String corrFirstM2 = """
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tm2 JOIN um2 ON tm2.tval = um2.uid WHERE tm2.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2m2 JOIN u2m2 ON (t2m2.tk = 1 AND u2m2.uid = 11) OR (t2m2.tk = 91 AND u2m2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """;
            assertQuery(corrFirstM2).noLeakCheck().expectSize().returns(expectedM2);
            assertColumnTypes(corrFirstM2, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.STRING);

            String reversedM2 = """
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t2m2 JOIN u2m2 ON (t2m2.tk = 1 AND u2m2.uid = 11) OR (t2m2.tk = 91 AND u2m2.uid = 2)
                        UNION ALL
                        SELECT * FROM tm2 JOIN um2 ON tm2.tval = um2.uid WHERE tm2.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """;
            assertQuery(reversedM2).noLeakCheck().expectSize().returns(expectedM2);
            assertColumnTypes(reversedM2, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.STRING);

            // Richer column types: VARCHAR, DOUBLE, SYMBOL, TIMESTAMP
            execute("CREATE TABLE tr (tk INT, v VARCHAR, ts TIMESTAMP)");
            execute("INSERT INTO tr VALUES (1, 'v1', '2024-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE ur (uid VARCHAR, d DOUBLE, sym SYMBOL)");
            execute("INSERT INTO ur VALUES ('v1', 1.5, 'S1')");
            execute("CREATE TABLE tr2 (tk INT, v VARCHAR, ts TIMESTAMP)");
            execute("INSERT INTO tr2 VALUES (9, 'v9', '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE ur2 (uid VARCHAR, d DOUBLE, sym SYMBOL)");
            execute("INSERT INTO ur2 VALUES ('v9', 9.5, 'S9')");

            String richSql = """
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tr JOIN ur ON tr.v = ur.uid WHERE tr.tk = o.ok
                        UNION ALL
                        SELECT * FROM tr2 JOIN ur2 ON tr2.v = ur2.uid
                    ) s
                    ORDER BY o.ok, s.tk
                    """;
            assertQuery(richSql).noLeakCheck().expectSize().returns("""
                    ok\ttk\tv\tts\tuid\td\tsym
                    1\t1\tv1\t2024-01-01T00:00:00.000000Z\tv1\t1.5\tS1
                    1\t9\tv9\t2024-01-02T00:00:00.000000Z\tv9\t9.5\tS9
                    2\t9\tv9\t2024-01-02T00:00:00.000000Z\tv9\t9.5\tS9
                    3\t9\tv9\t2024-01-02T00:00:00.000000Z\tv9\t9.5\tS9
                    """);
        });
    }

    @Test
    public void testBareStarMultiTableJoinAllSetOpsAndLateralTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            execute("CREATE TABLE t (tk INT, tval INT)");
            execute("INSERT INTO t VALUES (1, 10), (3, 30)");

            execute("CREATE TABLE u (uid INT, uval INT)");
            execute("INSERT INTO u VALUES (10, 100), (30, 300), (2, 20), (11, 110)");

            execute("CREATE TABLE t2 (tk INT, tval INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (91, 910)");

            execute("CREATE TABLE u2 (uid INT, uval INT)");
            execute("INSERT INTO u2 VALUES (11, 110), (2, 20)");

            execute("CREATE TABLE t2_ov (tk INT, tval INT)");
            execute("INSERT INTO t2_ov VALUES (1, 10), (91, 910)");

            execute("CREATE TABLE u2_ov (uid INT, uval INT)");
            execute("INSERT INTO u2_ov VALUES (10, 100), (2, 20)");

            String expectedUnionAll = """
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    1\t91\t910\t2\t20
                    2\t1\t100\t11\t110
                    2\t91\t910\t2\t20
                    3\t1\t100\t11\t110
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """;

            // UNION ALL + CROSS JOIN LATERAL
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedUnionAll);

            // UNION (distinct)
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION
                        SELECT * FROM t2_ov JOIN u2_ov ON (t2_ov.tk = 1 AND u2_ov.uid = 10) OR (t2_ov.tk = 91 AND u2_ov.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t91\t910\t2\t20
                    2\t1\t10\t10\t100
                    2\t91\t910\t2\t20
                    3\t1\t10\t10\t100
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """);

            // EXCEPT
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        EXCEPT
                        SELECT * FROM t2_ov JOIN u2_ov ON (t2_ov.tk = 1 AND u2_ov.uid = 10) OR (t2_ov.tk = 91 AND u2_ov.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    3\t3\t30\t30\t300
                    """);

            // INTERSECT
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        INTERSECT
                        SELECT * FROM t2_ov JOIN u2_ov ON (t2_ov.tk = 1 AND u2_ov.uid = 10) OR (t2_ov.tk = 91 AND u2_ov.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    """);

            // INNER JOIN LATERAL with trivial and non-trivial ON
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    INNER JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s ON true
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedUnionAll);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    INNER JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s ON s.uval >= 100
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    2\t1\t100\t11\t110
                    3\t1\t100\t11\t110
                    3\t3\t30\t30\t300
                    """);

            // LEFT JOIN LATERAL with unmatched outer rows producing NULLs
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        EXCEPT
                        SELECT * FROM t2_ov JOIN u2_ov ON (t2_ov.tk = 1 AND u2_ov.uid = 10) OR (t2_ov.tk = 91 AND u2_ov.uid = 2)
                    ) s ON true
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\tnull\tnull\tnull\tnull
                    2\tnull\tnull\tnull\tnull
                    3\t3\t30\t30\t300
                    """);

            // Explicit outer projection (no outer s.*), correlated ON, and implicit SELECT shorthand
            assertQuery("""
                    SELECT o.ok, s.tk, s.tval, s.uid, s.uval
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid AND t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedUnionAll);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedUnionAll);

            // Same-table pair (correlated + uncorrelated)
            execute("CREATE TABLE ts (tk INT, tval INT)");
            execute("INSERT INTO ts VALUES (1, 10), (3, 30), (0, 2), (0, 11)");
            execute("CREATE TABLE us (uid INT, uval INT)");
            execute("INSERT INTO us VALUES (10, 100), (30, 300), (2, 20), (11, 110)");

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM ts JOIN us ON ts.tval = us.uid WHERE ts.tk = o.ok
                        UNION ALL
                        SELECT * FROM ts JOIN us ON ts.tval = us.uid WHERE ts.tk = 0
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t0\t2\t2\t20
                    1\t0\t11\t11\t110
                    1\t1\t10\t10\t100
                    2\t0\t2\t2\t20
                    2\t0\t11\t11\t110
                    3\t0\t2\t2\t20
                    3\t0\t11\t11\t110
                    3\t3\t30\t30\t300
                    """);

            // NULL outer key and empty table cases
            execute("CREATE TABLE o_null (ok INT)");
            execute("INSERT INTO o_null VALUES (1), (null)");
            assertQuery("""
                    SELECT o_null.ok, s.*
                    FROM o_null
                    LEFT JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o_null.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON t2.tk = 91 AND u2.uid = 2
                    ) s ON true
                    ORDER BY o_null.ok, s.tk, s.tval
                    """).noLeakCheck().returns("""
                    ok\ttk\ttval\tuid\tuval
                    null\t91\t910\t2\t20
                    1\t1\t10\t10\t100
                    1\t91\t910\t2\t20
                    """);

            execute("CREATE TABLE o_empty (ok INT)");
            assertQuery("""
                    SELECT o_empty.ok, s.*
                    FROM o_empty
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o_empty.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON t2.tk = 91 AND u2.uid = 2
                    ) s
                    """).noLeakCheck().noRandomAccess().returns("ok\ttk\ttval\tuid\tuval\n");
        });
    }

    @Test
    public void testDistinctStarSetOpAndNonSetOp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            execute("CREATE TABLE t (tk INT, tval INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 10), (3, 30)");

            execute("CREATE TABLE u (uid INT, uval INT)");
            execute("INSERT INTO u VALUES (10, 100), (30, 300)");

            execute("CREATE TABLE t2 (tk INT, tval INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (1, 100), (91, 910)");

            execute("CREATE TABLE u2 (uid INT, uval INT)");
            execute("INSERT INTO u2 VALUES (11, 110), (2, 20)");

            String distinctSetOp = """
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT DISTINCT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """;

            String expectedSetOp = """
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    1\t91\t910\t2\t20
                    2\t1\t100\t11\t110
                    2\t91\t910\t2\t20
                    3\t1\t100\t11\t110
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """;

            assertQuery(distinctSetOp).noLeakCheck().expectSize().returns(expectedSetOp);

            // Non-set-op SELECT DISTINCT * with non-equality predicate
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT * FROM t WHERE t.tk >= o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval
                    """).noLeakCheck().returns("""
                    ok\ttk\ttval
                    1\t1\t10
                    1\t3\t30
                    2\t3\t30
                    3\t3\t30
                    """);
        });
    }

    @Test
    public void testLimitWindowMultiKeyAndNestedSetOp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            execute("CREATE TABLE t (tk INT, tval INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 30), (3, 30)");

            execute("CREATE TABLE u (uid INT, uval INT)");
            execute("INSERT INTO u VALUES (10, 100), (30, 300)");

            execute("CREATE TABLE t2 (tk INT, tval INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (91, 910)");

            execute("CREATE TABLE u2 (uid INT, uval INT)");
            execute("INSERT INTO u2 VALUES (11, 110), (2, 20)");

            // LIMIT inside subquery-wrapped bare * set-op branch
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM (SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok ORDER BY u.uid LIMIT 1) sub1
                        UNION ALL
                        SELECT * FROM (SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2) ORDER BY u2.uid LIMIT 1) sub2
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t91\t910\t2\t20
                    2\t91\t910\t2\t20
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """);

            // Window function alongside bare *
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT *, sum(u.uval) OVER (ORDER BY u.uid) AS w
                        FROM t JOIN u ON t.tval = u.uid
                        WHERE t.tk = o.ok
                        UNION ALL
                        SELECT *, 0.0 AS w
                        FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval, s.w
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval\tw
                    1\t1\t10\t10\t100\t100.0
                    1\t1\t30\t30\t300\t400.0
                    1\t1\t100\t11\t110\t0.0
                    1\t91\t910\t2\t20\t0.0
                    2\t1\t100\t11\t110\t0.0
                    2\t91\t910\t2\t20\t0.0
                    3\t1\t100\t11\t110\t0.0
                    3\t3\t30\t30\t300\t300.0
                    3\t91\t910\t2\t20\t0.0
                    """);

            // Multi-key outer correlation (2 outer columns)
            execute("CREATE TABLE o2k (k1 INT, k2 INT)");
            execute("INSERT INTO o2k VALUES (1, 150), (2, 50), (3, 250)");

            assertQuery("""
                    SELECT o2k.k1, o2k.k2, s.*
                    FROM o2k
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o2k.k1 AND u.uval > o2k.k2
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o2k.k1, o2k.k2, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    k1\tk2\ttk\ttval\tuid\tuval
                    1\t150\t1\t30\t30\t300
                    1\t150\t1\t100\t11\t110
                    1\t150\t91\t910\t2\t20
                    2\t50\t1\t100\t11\t110
                    2\t50\t91\t910\t2\t20
                    3\t250\t1\t100\t11\t110
                    3\t250\t3\t30\t30\t300
                    3\t250\t91\t910\t2\t20
                    """);

            // Nested set-op inside a set-op branch
            execute("CREATE TABLE t2_ov (tk INT, tval INT)");
            execute("INSERT INTO t2_ov VALUES (1, 10), (91, 910)");
            execute("CREATE TABLE u2_ov (uid INT, uval INT)");
            execute("INSERT INTO u2_ov VALUES (10, 100), (2, 20)");

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        (
                            SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                            UNION ALL
                            SELECT * FROM t2_ov JOIN u2_ov ON (t2_ov.tk = 1 AND u2_ov.uid = 10) OR (t2_ov.tk = 91 AND u2_ov.uid = 2)
                        )
                        EXCEPT
                        SELECT * FROM t2_ov JOIN u2_ov ON t2_ov.tk = 1 AND u2_ov.uid = 10
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t30\t30\t300
                    1\t91\t910\t2\t20
                    2\t91\t910\t2\t20
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """);
        });
    }

    @Test
    public void testNestedTwoLevelLateralSetOpWildcards() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            execute("CREATE TABLE o2 (k2 INT)");
            execute("INSERT INTO o2 VALUES (10), (30)");

            execute("CREATE TABLE t (tk INT, tval INT)");
            execute("INSERT INTO t VALUES (1, 10), (3, 30)");

            execute("CREATE TABLE u (uid INT, uval INT)");
            execute("INSERT INTO u VALUES (10, 100), (30, 300)");

            execute("CREATE TABLE t2 (tk INT, tval INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (91, 910)");

            execute("CREATE TABLE u2 (uid INT, uval INT)");
            execute("INSERT INTO u2 VALUES (11, 110), (2, 20)");

            String expectedBothDepths = """
                    ok\tk2\ttk\ttval\tuid\tuval
                    1\t10\t1\t10\t10\t100
                    1\t10\t91\t910\t2\t20
                    2\t10\t91\t910\t2\t20
                    3\t10\t91\t910\t2\t20
                    3\t30\t3\t30\t30\t300
                    """;

            // Branch 1 correlated at depth 1 & depth 2 (hits correlatedSetOpWrappers with
            // isOuterRefWildcardExcluded == true); Branch 2 correlated at depth 2 only
            assertQuery("""
                    SELECT o.ok, s1.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o2.k2, s2.*
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok AND u.uid = o2.k2
                            UNION ALL
                            SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2) WHERE u2.uid = o2.k2 / 5
                        ) s2
                    ) s1
                    ORDER BY o.ok, s1.k2, s1.tk, s1.tval, s1.uid, s1.uval
                    """).noLeakCheck().expectSize().returns(expectedBothDepths);

            // Reversed: Branch 1 correlated at depth 2 only; Branch 2 correlated at depth 1 & depth 2
            // (hits correlatedSetOpWrappers with isOuterRefWildcardExcluded == false)
            assertQuery("""
                    SELECT o.ok, s1.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o2.k2, s2.*
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2) WHERE u2.uid = o2.k2 / 5
                            UNION ALL
                            SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok AND u.uid = o2.k2
                        ) s2
                    ) s1
                    ORDER BY o.ok, s1.k2, s1.tk, s1.tval, s1.uid, s1.uval
                    """).noLeakCheck().expectSize().returns(expectedBothDepths);

            // Cross-depth: Branch 1 uncorrelated at depth 2 (uncorrelatedSetOpWrappers),
            // correlated at depth 1; Branch 2 correlated at depth 2 only
            assertQuery("""
                    SELECT o.ok, s1.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o2.k2, s2.*
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                            UNION ALL
                            SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2) WHERE u2.uid = o2.k2 / 5
                        ) s2
                    ) s1
                    ORDER BY o.ok, s1.k2, s1.tk, s1.tval, s1.uid, s1.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\tk2\ttk\ttval\tuid\tuval
                    1\t10\t1\t10\t10\t100
                    1\t10\t91\t910\t2\t20
                    1\t30\t1\t10\t10\t100
                    2\t10\t91\t910\t2\t20
                    3\t10\t3\t30\t30\t300
                    3\t10\t91\t910\t2\t20
                    3\t30\t3\t30\t30\t300
                    """);

            // Scalar aggregate branch correlated at BOTH depth 2 and depth 1 (hits scalarSetOpWrappers)
            // paired with bare * multi-table join branch
            assertQuery("""
                    SELECT o.ok, s1.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o2.k2, s2.*
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT count(*)::INT tk, coalesce(sum(t.tval), 0)::INT tval, coalesce(min(u.uid), 2)::INT uid, coalesce(max(u.uval), 20)::INT uval
                            FROM t JOIN u ON t.tval = u.uid
                            WHERE t.tk = o.ok AND u.uid = o2.k2
                            UNION ALL
                            SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2) WHERE u2.uid = o2.k2 / 5
                        ) s2
                    ) s1
                    ORDER BY o.ok, s1.k2, s1.tk, s1.tval, s1.uid, s1.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\tk2\ttk\ttval\tuid\tuval
                    1\t10\t1\t10\t10\t100
                    1\t10\t91\t910\t2\t20
                    1\t30\t0\t0\t2\t20
                    2\t10\t0\t0\t2\t20
                    2\t10\t91\t910\t2\t20
                    2\t30\t0\t0\t2\t20
                    3\t10\t0\t0\t2\t20
                    3\t10\t91\t910\t2\t20
                    3\t30\t1\t30\t30\t300
                    """);
        });
    }

    @Test
    public void testPlanHasNoExtraSelectedRecord() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("CREATE TABLE t (tk INT, tval INT)");
            execute("CREATE TABLE u (uid INT, uval INT)");
            execute("CREATE TABLE t2 (tk INT, tval INT)");
            execute("CREATE TABLE u2 (uid INT, uval INT)");

            // Multi-table bare * compiles to the same single SelectedRecord on the correlated branch
            // as an explicit projection (no stacked SelectedRecord wrapper at runtime)
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON t2.tval = u2.uid
                    ) s
                    """).noLeakCheck().withBatchPlan("""
                    --------------------------------------------------------
                    |  Id | Operation                    | Table | Workers |
                    --------------------------------------------------------
                    |   0 | Projection                   |       |       1 |
                    |*  1 | └─Hash Join                  |       |       1 |
                    |   2 |   ├─Table Scan               | o     |       1 |
                    |   3 |   └─Hash Build               |       |       1 |
                    |   4 |     └─Union All              |       |       1 |
                    |   5 |       ├─Projection           |       |       1 |
                    |*  6 |       │ └─Hash Join          |       |       1 |
                    |   7 |       │   ├─Table Scan       | t     |       1 |
                    |   8 |       │   └─Hash Build       |       |       1 |
                    |   9 |       │     └─Table Scan     | u     |       1 |
                    |  10 |       └─Projection           |       |       1 |
                    |  11 |         └─Cross Join         |       |       1 |
                    |  12 |           ├─Projection       |       |       1 |
                    |* 13 |           │ └─Hash Join      |       |       1 |
                    |  14 |           │   ├─Table Scan   | t2    |       1 |
                    |  15 |           │   └─Hash Build   |       |       1 |
                    |  16 |           │     └─Table Scan | u2    |       1 |
                    |  17 |           └─Build            |       |       1 |
                    |  18 |             └─Group By       |       |       1 |
                    |  19 |               └─Table Scan   | o     |       1 |
                    --------------------------------------------------------
                    
                       0 - columns: [o.ok, s.tk, s.tval, s.uid, s.uval]
                       1 - condition: o.ok = s.__qdb_outer_ref__0_ok
                       5 - columns: [t.tk, t.tval, u.uid, u.uval, t.tk AS __qdb_outer_ref__0_ok]
                       6 - condition: t.tval = u.uid
                      10 - columns: [tk, tval, uid, uval, __qdb_outer_ref__0.__qdb_outer_ref__0_ok]
                      12 - columns: [t2.tk, t2.tval, u2.uid, u2.uval]
                      13 - condition: t2.tval = u2.uid
                      18 - keys: [ok AS __qdb_outer_ref__0_ok]
                           values: []
                    """).assertsPlan("""
                    SelectedRecord
                        Hash Join
                          condition: s.__qdb_outer_ref__0_ok=o.ok
                            PageFrame
                                Row forward scan
                                Frame forward scan on: o
                            Hash
                                Union All
                                    SelectedRecord
                                        Hash Join Light
                                          condition: u.uid=t.tval
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: u
                                    SelectedRecord
                                        Cross Join
                                            SelectedRecord
                                                Hash Join Light
                                                  condition: u2.uid=t2.tval
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t2
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: u2
                                            GroupBy vectorized: true workers: 1
                                              keys: [ok]
                                              values: [count(*)]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: o
                    """);

            // Single-table bare * elides the normalization wrapper completely (entity == true)
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2
                    ) s
                    """).noLeakCheck().withBatchPlan("""
                    ----------------------------------------------------------
                    |  Id | Operation                      | Table | Workers |
                    ----------------------------------------------------------
                    |   0 | Projection                     |       |       1 |
                    |*  1 | └─Hash Join                    |       |       1 |
                    |   2 |   ├─Table Scan                 | o     |       1 |
                    |   3 |   └─Hash Build                 |       |       1 |
                    |   4 |     └─Union All                |       |       1 |
                    |   5 |       ├─Projection             |       |       1 |
                    |*  6 |       │ └─Hash Join            |       |       1 |
                    |   7 |       │   ├─Table Scan         | t     |       1 |
                    |   8 |       │   └─Hash Build         |       |       1 |
                    |   9 |       │     └─Shared Result #1 |       |       1 |
                    |  10 |       │       └─Group By       |       |       1 |
                    |  11 |       │         └─Table Scan   | o     |       1 |
                    |  12 |       └─Projection             |       |       1 |
                    |  13 |         └─Cross Join           |       |       1 |
                    |  14 |           ├─Table Scan         | t2    |       1 |
                    |  15 |           └─Shared Read #1     |       |       1 |
                    ----------------------------------------------------------
                    
                       0 - columns: [o.ok, s.tk, s.tval]
                       1 - condition: o.ok = s.__qdb_outer_ref__0_ok
                       5 - columns: [tk, tval, __qdb_outer_ref__0.__qdb_outer_ref__0_ok]
                       6 - condition: tk = __qdb_outer_ref__0.__qdb_outer_ref__0_ok
                       9 - rows: stored for 2 readers
                      10 - keys: [ok AS __qdb_outer_ref__0_ok]
                           values: []
                      12 - columns: [tk, tval, __qdb_outer_ref__0_1.__qdb_outer_ref__0_ok]
                    
                    Note
                      - operation 13 builds the input that reports fewer rows when it executes and probes the other
                    """).assertsPlan("""
                    SelectedRecord
                        Hash Join
                          condition: s.__qdb_outer_ref__0_ok=o.ok
                            PageFrame
                                Row forward scan
                                Frame forward scan on: o
                            Hash
                                Union All
                                    SelectedRecord
                                        Hash Join Light
                                          condition: __qdb_outer_ref__0_ok=tk
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                            Hash
                                                GroupBy vectorized: true workers: 1
                                                  keys: [ok]
                                                  values: [count(*)]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: o
                                    SelectedRecord
                                        Cross Join
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                            SelectedRecord
                                                (Shared)
                                                    GroupBy vectorized: true workers: 1
                                                      keys: [ok]
                                                      values: [count(*)]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: o
                    """);
        });
    }

    @Test
    public void testReversedAndAsymmetricBranchShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            execute("CREATE TABLE t (tk INT, tval INT)");
            execute("INSERT INTO t VALUES (1, 10), (3, 30)");

            execute("CREATE TABLE u (uid INT, uval INT)");
            execute("INSERT INTO u VALUES (10, 100), (30, 300)");

            execute("CREATE TABLE t2 (tk INT, tval INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (91, 910)");

            execute("CREATE TABLE u2 (uid INT, uval INT)");
            execute("INSERT INTO u2 VALUES (11, 110), (2, 20)");

            execute("CREATE TABLE t_narrow (tk INT)");
            execute("INSERT INTO t_narrow VALUES (1), (3)");

            execute("CREATE TABLE u_wide (tval INT, uid INT, uval INT)");
            execute("INSERT INTO u_wide VALUES (10, 1, 100), (30, 3, 300)");

            execute("CREATE TABLE wide4 (tk INT, tval INT, uid INT, uval INT)");
            execute("INSERT INTO wide4 VALUES (1, 100, 11, 110), (2, 910, 2, 20), (91, 910, 2, 20)");

            // Uncorrelated first, correlated bare * multi-table join second
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                        UNION ALL
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    1\t91\t910\t2\t20
                    2\t1\t100\t11\t110
                    2\t91\t910\t2\t20
                    3\t1\t100\t11\t110
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """);

            // Constant branch paired with correlated bare * multi-table join (both orders)
            String expectedConst = """
                    ok\ttk\ttval\tuid\tuval
                    1\t0\t0\t2\t20
                    1\t1\t10\t10\t100
                    2\t0\t0\t2\t20
                    3\t0\t0\t2\t20
                    3\t3\t30\t30\t300
                    """;

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT 0 tk, 0 tval, 2 uid, 20 uval
                        UNION ALL
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedConst);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT 0 tk, 0 tval, 2 uid, 20 uval
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedConst);

            // Both correlated with asymmetric table widths (1+3 vs 2+2)
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t_narrow JOIN u_wide ON t_narrow.tk = u_wide.uid WHERE t_narrow.tk = o.ok
                        UNION ALL
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t1\t100
                    1\t1\t10\t10\t100
                    3\t3\t30\t3\t300
                    3\t3\t30\t30\t300
                    """);

            // Both correlated: bare * multi-table join vs explicit column list
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT t2.tk, t2.tval, u2.uid, u2.uval
                        FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                        WHERE t2.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    3\t3\t30\t30\t300
                    """);

            // Both correlated: 2-table bare * vs 1-table bare *
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM wide4 WHERE wide4.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    2\t2\t910\t2\t20
                    3\t3\t30\t30\t300
                    """);

            // Correlated bare * multi-table join vs correlated scalar aggregate (both orders)
            String expectedScalar = """
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t10\t10\t100
                    2\t0\t0\t2\t20
                    3\t1\t30\t30\t300
                    3\t3\t30\t30\t300
                    """;

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT count(*)::INT tk, coalesce(sum(t.tval), 0)::INT tval, coalesce(min(u.uid), 2)::INT uid, coalesce(max(u.uval), 20)::INT uval
                        FROM t JOIN u ON t.tval = u.uid
                        WHERE t.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedScalar);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT count(*)::INT tk, coalesce(sum(t.tval), 0)::INT tval, coalesce(min(u.uid), 2)::INT uid, coalesce(max(u.uval), 20)::INT uval
                        FROM t JOIN u ON t.tval = u.uid
                        WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedScalar);
        });
    }

    @Test
    public void testRightAndFullJoinThenJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            execute("CREATE TABLE tr (tk INT, tval INT)");
            execute("INSERT INTO tr VALUES (1, 10)");
            execute("CREATE TABLE ur (uid INT, uval INT)");
            execute("INSERT INTO ur VALUES (10, 100), (20, 200)");
            execute("CREATE TABLE vr_int (vk INT, vid INT, vval INT)");
            execute("INSERT INTO vr_int VALUES (1, 10, 1000), (2, 20, 2000)");
            execute("CREATE TABLE vr_str (vk INT, vid INT, vval STRING)");
            execute("INSERT INTO vr_str VALUES (1, 10, 'v1'), (2, 20, 'v2')");

            execute("CREATE TABLE tr2 (tk INT, tval INT)");
            execute("INSERT INTO tr2 VALUES (9, 10), (8, 20)");
            execute("CREATE TABLE ur2 (uid INT, uval INT)");
            execute("INSERT INTO ur2 VALUES (10, 100), (20, 200)");
            execute("CREATE TABLE vr2_int (vk INT, vid INT, vval INT)");
            execute("INSERT INTO vr2_int VALUES (1, 10, 2), (2, 20, 3), (99, 10, 2)");
            execute("CREATE TABLE vr2_str (vk INT, vid INT, vval STRING)");
            execute("INSERT INTO vr2_str VALUES (1, 10, 'x1'), (2, 20, 'x2'), (99, 10, 'x99')");

            String expectedMixedInt = """
                    ok\ttk\ttval\tuid\tuval\tvk\tvid\tvval
                    1\t1\t10\t10\t100\t1\t10\t1000
                    1\t9\t10\t10\t100\t99\t10\t2
                    2\tnull\tnull\t20\t200\t2\t20\t2000
                    2\t9\t10\t10\t100\t99\t10\t2
                    3\t9\t10\t10\t100\t99\t10\t2
                    """;

            // Correlated RIGHT JOIN ... JOIN UNION ALL uncorrelated JOIN ... JOIN (forward & reversed)
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tr RIGHT JOIN ur ON tr.tval = ur.uid JOIN vr_int ON ur.uid = vr_int.vid WHERE vr_int.vk = o.ok
                        UNION ALL
                        SELECT * FROM tr2 JOIN ur2 ON tr2.tval = ur2.uid JOIN vr2_int ON ur2.uid = vr2_int.vid WHERE vr2_int.vk = 99
                    ) s
                    ORDER BY o.ok, s.tk, s.uid, s.vk
                    """).noLeakCheck().expectSize().returns(expectedMixedInt);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tr2 JOIN ur2 ON tr2.tval = ur2.uid JOIN vr2_int ON ur2.uid = vr2_int.vid WHERE vr2_int.vk = 99
                        UNION ALL
                        SELECT * FROM tr RIGHT JOIN ur ON tr.tval = ur.uid JOIN vr_int ON ur.uid = vr_int.vid WHERE vr_int.vk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.uid, s.vk
                    """).noLeakCheck().expectSize().returns(expectedMixedInt);

            // Mixed with STRING vval: assert vid stays INT (no INT -> STRING widening)
            String rjMixedStr = """
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tr RIGHT JOIN ur ON tr.tval = ur.uid JOIN vr_str ON ur.uid = vr_str.vid WHERE vr_str.vk = o.ok
                        UNION ALL
                        SELECT * FROM tr2 JOIN ur2 ON tr2.tval = ur2.uid JOIN vr2_str ON ur2.uid = vr2_str.vid WHERE vr2_str.vk = 99
                    ) s
                    ORDER BY o.ok, s.tk, s.uid, s.vk
                    """;
            assertQuery(rjMixedStr).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval\tvk\tvid\tvval
                    1\t1\t10\t10\t100\t1\t10\tv1
                    1\t9\t10\t10\t100\t99\t10\tx99
                    2\tnull\tnull\t20\t200\t2\t20\tv2
                    2\t9\t10\t10\t100\t99\t10\tx99
                    3\t9\t10\t10\t100\t99\t10\tx99
                    """);
            assertColumnTypes(rjMixedStr, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.INT, ColumnType.STRING);

            // Correlated ON on RIGHT JOIN ... JOIN
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tr RIGHT JOIN ur ON tr.tval = ur.uid AND tr.tk = o.ok JOIN vr_str ON ur.uid = vr_str.vid
                        UNION ALL
                        SELECT * FROM tr2 JOIN ur2 ON tr2.tval = ur2.uid JOIN vr2_str ON ur2.uid = vr2_str.vid WHERE vr2_str.vk = 99
                    ) s
                    ORDER BY o.ok, s.tk, s.uid, s.vk
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval\tvk\tvid\tvval
                    1\tnull\tnull\t20\t200\t2\t20\tv2
                    1\t1\t10\t10\t100\t1\t10\tv1
                    1\t9\t10\t10\t100\t99\t10\tx99
                    2\tnull\tnull\t10\t100\t1\t10\tv1
                    2\tnull\tnull\t20\t200\t2\t20\tv2
                    2\t9\t10\t10\t100\t99\t10\tx99
                    3\tnull\tnull\t10\t100\t1\t10\tv1
                    3\tnull\tnull\t20\t200\t2\t20\tv2
                    3\t9\t10\t10\t100\t99\t10\tx99
                    """);

            // Both correlated: RIGHT JOIN ... JOIN (insertPos=2) paired with JOIN ... JOIN (insertPos=1)
            String expectedBothCorr = """
                    ok\ttk\ttval\tuid\tuval\tvk\tvid\tvval
                    1\t1\t10\t10\t100\t1\t10\t1000
                    1\t9\t10\t10\t100\t1\t10\t2
                    2\tnull\tnull\t20\t200\t2\t20\t2000
                    2\t8\t20\t20\t200\t2\t20\t3
                    """;

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tr RIGHT JOIN ur ON tr.tval = ur.uid JOIN vr_int ON ur.uid = vr_int.vid WHERE vr_int.vk = o.ok
                        UNION ALL
                        SELECT * FROM tr2 JOIN ur2 ON tr2.tval = ur2.uid JOIN vr2_int ON ur2.uid = vr2_int.vid WHERE vr2_int.vk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.uid, s.vk
                    """).noLeakCheck().expectSize().returns(expectedBothCorr);

            // Both correlated: FULL JOIN ... JOIN paired with JOIN ... JOIN
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM tr FULL JOIN ur ON tr.tval = ur.uid JOIN vr_int ON coalesce(tr.tval, ur.uid) = vr_int.vid WHERE vr_int.vk = o.ok
                        UNION ALL
                        SELECT * FROM tr2 JOIN ur2 ON tr2.tval = ur2.uid JOIN vr2_int ON ur2.uid = vr2_int.vid WHERE vr2_int.vk = o.ok
                    ) s
                    ORDER BY o.ok, s.tk, s.uid, s.vk
                    """).noLeakCheck().expectSize().returns(expectedBothCorr);
        });
    }

    @Test
    public void testWrappedSubqueryTrailingExprDuplicateAndQualifiedWildcards() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            execute("CREATE TABLE t (tk INT, tval INT)");
            execute("INSERT INTO t VALUES (1, 10), (3, 30)");

            execute("CREATE TABLE u (uid INT, uval INT)");
            execute("INSERT INTO u VALUES (10, 100), (30, 300)");

            execute("CREATE TABLE t2 (tk INT, tval INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (91, 910)");

            execute("CREATE TABLE u2 (uid INT, uval INT)");
            execute("INSERT INTO u2 VALUES (11, 110), (2, 20)");

            String expectedJoinUnion = """
                    ok\ttk\ttval\tuid\tuval
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    1\t91\t910\t2\t20
                    2\t1\t100\t11\t110
                    2\t91\t910\t2\t20
                    3\t1\t100\t11\t110
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """;

            // Subquery-wrapped bare * over multi-table join
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM (SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok) sub
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedJoinUnion);

            // Qualified sub.* over correlated subquery, and sub.*, u.* over correlated subquery + join
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT sub.* FROM (SELECT * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok) sub
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedJoinUnion);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT sub.*, u.* FROM (SELECT * FROM t WHERE t.tk = o.ok) sub JOIN u ON sub.tval = u.uid
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedJoinUnion);

            // Correlated join branch inside bare SELECT *
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM t JOIN (SELECT * FROM u WHERE u.uid = o.ok * 10) sub ON t.tval = sub.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval
                    """).noLeakCheck().expectSize().returns(expectedJoinUnion);

            // Single-table SELECT *, expr (key must land after expr)
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT *, 99 AS extra FROM t WHERE t.tk = o.ok
                        UNION ALL
                        SELECT *, 99 AS extra FROM t2
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.extra
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\textra
                    1\t1\t10\t99
                    1\t1\t100\t99
                    1\t91\t910\t99
                    2\t1\t100\t99
                    2\t91\t910\t99
                    3\t1\t100\t99
                    3\t3\t30\t99
                    3\t91\t910\t99
                    """);

            // Multi-table SELECT *, expr
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT *, 99 AS extra FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT *, 99 AS extra FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.uval, s.extra
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval\textra
                    1\t1\t10\t10\t100\t99
                    1\t1\t100\t11\t110\t99
                    1\t91\t910\t2\t20\t99
                    2\t1\t100\t11\t110\t99
                    2\t91\t910\t2\t20\t99
                    3\t1\t100\t11\t110\t99
                    3\t3\t30\t30\t300\t99
                    3\t91\t910\t2\t20\t99
                    """);

            // Duplicate bare wildcards (*, *) on single table and multi-table join
            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT *, * FROM t WHERE t.tk = o.ok
                        UNION ALL
                        SELECT *, * FROM t2
                    ) s
                    ORDER BY o.ok, s.tk, s.tval
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\ttk1\ttval1
                    1\t1\t10\t1\t10
                    1\t1\t100\t1\t100
                    1\t91\t910\t91\t910
                    2\t1\t100\t1\t100
                    2\t91\t910\t91\t910
                    3\t1\t100\t1\t100
                    3\t3\t30\t3\t30
                    3\t91\t910\t91\t910
                    """);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT *, * FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT *, * FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid
                    """).noLeakCheck().expectSize().returns("""
                    ok\ttk\ttval\tuid\tuval\ttk1\ttval1\tuid1\tuval1
                    1\t1\t10\t10\t100\t1\t10\t10\t100
                    1\t1\t100\t11\t110\t1\t100\t11\t110
                    1\t91\t910\t2\t20\t91\t910\t2\t20
                    2\t1\t100\t11\t110\t1\t100\t11\t110
                    2\t91\t910\t2\t20\t91\t910\t2\t20
                    3\t1\t100\t11\t110\t1\t100\t11\t110
                    3\t3\t30\t30\t300\t3\t30\t30\t300
                    3\t91\t910\t2\t20\t91\t910\t2\t20
                    """);

            // User explicitly projects o.ok alongside bare * and qualified t.*, u.*
            String expectedMyOk = """
                    ok\ttk\ttval\tuid\tuval\tmy_ok
                    1\t1\t10\t10\t100\t1
                    1\t1\t100\t11\t110\t0
                    1\t91\t910\t2\t20\t0
                    2\t1\t100\t11\t110\t0
                    2\t91\t910\t2\t20\t0
                    3\t1\t100\t11\t110\t0
                    3\t3\t30\t30\t300\t3
                    3\t91\t910\t2\t20\t0
                    """;

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT *, o.ok AS my_ok FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT *, 0 AS my_ok FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.my_ok
                    """).noLeakCheck().expectSize().returns(expectedMyOk);

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT t.*, u.*, o.ok AS my_ok FROM t JOIN u ON t.tval = u.uid WHERE t.tk = o.ok
                        UNION ALL
                        SELECT t2.*, u2.*, 0 AS my_ok FROM t2 JOIN u2 ON (t2.tk = 1 AND u2.uid = 11) OR (t2.tk = 91 AND u2.uid = 2)
                    ) s
                    ORDER BY o.ok, s.tk, s.tval, s.uid, s.my_ok
                    """).noLeakCheck().expectSize().returns(expectedMyOk);

            // Duplicate column names across joined tables
            execute("CREATE TABLE td (id INT, val INT)");
            execute("INSERT INTO td VALUES (1, 10), (3, 30)");
            execute("CREATE TABLE ud (id INT, val INT)");
            execute("INSERT INTO ud VALUES (10, 100), (30, 300)");
            execute("CREATE TABLE td2 (id INT, val INT)");
            execute("INSERT INTO td2 VALUES (1, 100), (91, 910)");
            execute("CREATE TABLE ud2 (id INT, val INT)");
            execute("INSERT INTO ud2 VALUES (11, 110), (2, 20)");

            assertQuery("""
                    SELECT o.ok, s.*
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT * FROM td JOIN ud ON td.val = ud.id WHERE td.id = o.ok
                        UNION ALL
                        SELECT * FROM td2 JOIN ud2 ON (td2.id = 1 AND ud2.id = 11) OR (td2.id = 91 AND ud2.id = 2)
                    ) s
                    ORDER BY o.ok, s.id, s.val, s.id1, s.val1
                    """).noLeakCheck().expectSize().returns("""
                    ok\tid\tval\tid1\tval1
                    1\t1\t10\t10\t100
                    1\t1\t100\t11\t110
                    1\t91\t910\t2\t20
                    2\t1\t100\t11\t110
                    2\t91\t910\t2\t20
                    3\t1\t100\t11\t110
                    3\t3\t30\t30\t300
                    3\t91\t910\t2\t20
                    """);
        });
    }

    private void assertColumnTypes(String sql, int... expectedTypes) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            RecordMetadata metadata = factory.getMetadata();
            Assert.assertEquals(expectedTypes.length, metadata.getColumnCount());
            for (int i = 0; i < expectedTypes.length; i++) {
                Assert.assertEquals(
                        "column " + i + " (" + metadata.getColumnName(i) + ")",
                        ColumnType.nameOf(expectedTypes[i]),
                        ColumnType.nameOf(metadata.getColumnType(i))
                );
            }
        }
    }
}
