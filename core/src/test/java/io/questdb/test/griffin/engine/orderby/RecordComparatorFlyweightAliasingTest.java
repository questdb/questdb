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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class RecordComparatorFlyweightAliasingTest extends AbstractCairoTest {

    @Test
    public void testTreeSortOrderByCombinedFlyweightKeys() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        concat('k', (6 - x)::string) s,
                        concat('v', (6 - x)::varchar)::varchar v,
                        to_long256(6 - x, 0, 0, 0) l,
                        length(s) n
                    FROM t
                    ORDER BY n, s, v, l
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tv\tl\tn
                            k1\tv1\t0x01\t2
                            k2\tv2\t0x02\t2
                            k3\tv3\t0x03\t2
                            k4\tv4\t0x04\t2
                            k5\tv5\t0x05\t2
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndLong256Alias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        to_long256(6 - x, 0, 0, 0) l,
                        length(l::string) n
                    FROM t
                    ORDER BY n, l
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tn
                            0x01\t4
                            0x02\t4
                            0x03\t4
                            0x04\t4
                            0x05\t4
                            """);

            execute("CREATE TABLE ul (id INT, l LONG256)");
            execute("INSERT INTO ul VALUES (1, 0x05), (2, NULL), (3, 0x01), (4, 0x03)");
            assertQuery("SELECT l, length(l::string) n FROM ul ORDER BY n, l")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tn
                            \t-1
                            0x01\t4
                            0x03\t4
                            0x05\t4
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndStringAlias() throws Exception {
        assertStringAliasOrdering();
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndStringAliasWithMemoization() throws Exception {
        allowFunctionMemoization();
        assertStringAliasOrdering();
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndSymbolAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("SELECT concat('k', x::string)::symbol s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            k1\t2
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("""
                    SELECT
                        CASE WHEN x = 3 THEN NULL::symbol ELSE concat('k', x::string)::symbol END s,
                        coalesce(length(s), -1) n
                    FROM t
                    ORDER BY n, s
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            k1\t2
                            k2\t2
                            k4\t2
                            k5\t2
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndVarcharAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("SELECT concat('k', x::varchar)::varchar s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            k1\t2
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("SELECT concat('k', x::varchar)::varchar s, strpos(s, 'k'::varchar) p FROM t ORDER BY p, s DESC LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tp
                            k5\t1
                            k4\t1
                            k3\t1
                            k2\t1
                            k1\t1
                            """);

            execute("CREATE TABLE uv (v VARCHAR)");
            execute("INSERT INTO uv VALUES (''::varchar), (NULL), ('😀b'::varchar), ('😀a'::varchar), ('zzzzzzzzzzzzzzzzzzzz1'::varchar), ('aaaaaaaaaaaaaaaaaaaa2'::varchar)");
            assertQuery("""
                    SELECT
                        CASE WHEN v IS NULL THEN NULL ELSE concat('', v)::varchar END s,
                        coalesce(length(s), -1) n
                    FROM uv
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            \t0
                            😀a\t2
                            😀b\t2
                            aaaaaaaaaaaaaaaaaaaa2\t21
                            zzzzzzzzzzzzzzzzzzzz1\t21
                            """);
        });
    }

    @Test
    public void testWindowRankOrderByDerivedKeyAndStringAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        s,
                        n,
                        rank() OVER (ORDER BY n, s) r,
                        dense_rank() OVER (ORDER BY n, s) dr
                    FROM (SELECT concat('k', x::string) s, length(s) n FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn\tr\tdr
                            k1\t2\t1\t1
                            k2\t2\t2\t2
                            k3\t2\t3\t3
                            k4\t2\t4\t4
                            k5\t2\t5\t5
                            """);
        });
    }

    private void assertStringAliasOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            final String expectedAsc = """
                    s\tn
                    k1\t2
                    k2\t2
                    k3\t2
                    k4\t2
                    k5\t2
                    """;
            final String expectedDesc = """
                    s\tn
                    k5\t2
                    k4\t2
                    k3\t2
                    k2\t2
                    k1\t2
                    """;

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 5")
                    .returns(expectedAsc);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s DESC LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 5")
                    .returns(expectedDesc);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: -3")
                    .returns("""
                            s\tn
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light")
                    .returns(expectedAsc);

            assertQuery("SELECT concat('k', x::string) s, strpos(s, 'k') p FROM t ORDER BY p, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tp
                            k1\t1
                            k2\t1
                            k3\t1
                            k4\t1
                            k5\t1
                            """);

            assertQuery("""
                    SELECT concat('k', x::string) s, length(s) n
                    FROM (SELECT x FROM t WHERE x > 0 UNION ALL SELECT x FROM t WHERE x < 0)
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sort\n  keys: [n, s]")
                    .returns(expectedAsc);

            assertQuery("""
                    SELECT
                        concat('p', (6 - x)::string) s1,
                        concat('k', x::string) s2,
                        length(s2) n
                    FROM t
                    ORDER BY n, s1, s2
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s1\ts2\tn
                            p1\tk5\t2
                            p2\tk4\t2
                            p3\tk3\t2
                            p4\tk2\t2
                            p5\tk1\t2
                            """);

            execute("CREATE TABLE u (id INT, v STRING)");
            execute("""
                    INSERT INTO u VALUES
                    (1, ''),
                    (2, NULL),
                    (3, 'bbbbbbbbbbbbbbbbbbbb1'),
                    (4, 'aaaaaaaaaaaaaaaaaaaa2'),
                    (5, '😀b'),
                    (6, '😀a')
                    """);
            assertQuery("""
                    SELECT
                        CASE WHEN v IS NULL THEN NULL ELSE concat('', v) END s,
                        coalesce(length(s), -1) n
                    FROM u
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            \t0
                            😀a\t3
                            😀b\t3
                            aaaaaaaaaaaaaaaaaaaa2\t21
                            bbbbbbbbbbbbbbbbbbbb1\t21
                            """);
        });
    }
}
