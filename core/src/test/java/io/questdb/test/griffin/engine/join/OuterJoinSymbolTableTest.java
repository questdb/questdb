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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.NullIncludingSymbolTable;
import io.questdb.griffin.engine.functions.bool.StaticSymbolKeys;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.join.SymbolJoinKeyMapping;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that outer joins report {@code containsNullValue() == true} on static SYMBOL columns
 * from any nullable side, even when the underlying table has never stored a NULL, so downstream
 * fast paths (WINDOW JOIN fast path, ASOF/LT symbol join-key mappings) match NULL keys produced
 * by unmatched outer-join rows.
 */
public class OuterJoinSymbolTableTest extends AbstractCairoTest {

    @Test
    public void testAsOfJoinFullFatAndFastAndLightWindowJoinMatchesNullKey() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();

            // Unmatched orders (v=0 and v=3, plus v=4 under 600T tolerance) get side2 = NULL
            // and match the two NULL rows in marks (20 + 5 = 25, count = 2).
            final String expected = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\t\t25\t2
                    4\tB\t10\t1
                    """;
            final String expectedWithTolerance = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\t\t25\t2
                    4\t\t25\t2
                    """;

            final String windowJoinFast = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM (%s) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;

            // Full-fat ASOF JOIN and LT JOIN with plain table SYMBOL keys
            for (String[] joinCase : new String[][]{
                    {"ASOF JOIN", "", expected, "AsOf Join\n"},
                    {"LT JOIN", "", expected, "Lt Join\n"},
                    {"ASOF JOIN", " TOLERANCE 600T", expectedWithTolerance, "AsOf Join\n"},
                    {"LT JOIN", " TOLERANCE 600T", expectedWithTolerance, "Lt Join\n"},
            }) {
                final String inner = "SELECT o.ts ts, o.v, f.side side2 FROM orders o "
                        + joinCase[0] + " fills f ON (o.sym = f.side)" + joinCase[1];
                assertQuery(String.format(windowJoinFast, inner))
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .returns(joinCase[2]);

                // Also under default configuration with a non-random-access slave that still has a
                // static SYMBOL key, which selects the full-fat plan without fullFatJoins().
                final String innerDefaultFullFat = "SELECT o.ts ts, o.v, f.side side2 FROM orders o "
                        + joinCase[0] + " (SELECT f0.ts, f0.side, f0.q FROM fills f0 LT JOIN quotes) f ON (o.sym = f.side)" + joinCase[1];
                assertQuery(String.format(windowJoinFast, innerDefaultFullFat))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Window Fast Join", joinCase[3])
                        .returns(joinCase[2]);
            }

            // Default configuration: AsOf Join Fast and Lt Join Light
            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills f ON (o.sym = f.side)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join Fast")
                    .returns(expected);

            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills f ON (o.sym = f.side) TOLERANCE 600T"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join Fast")
                    .returns(expectedWithTolerance);

            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o LT JOIN fills f ON (o.sym = f.side)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "Lt Join Light")
                    .returns(expected);

            // INCLUDE PREVAILING on Window Fast Join
            final String windowJoinPrevailing = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM (SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills f ON (o.sym = f.side)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 second PRECEDING AND 0 FOLLOWING INCLUDE PREVAILING
                    """;
            assertQuery(windowJoinPrevailing)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join Fast")
                    .returns("""
                            v\tside2\tsx\tc
                            0\t\t20\t1
                            1\tB\t10\t1
                            2\tS\t30\t1
                            3\t\t5\t1
                            4\tB\t10\t1
                            """);

            // AsOf Join Light (random-access projection slave without TimeFrameCursor)
            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN (SELECT ts, side, q + 1 q1 FROM fills) f ON (o.sym = f.side)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join Light")
                    .returns(expected);

            // No-key ASOF / LT joins (Fast and Light)
            final String expectedNoKey = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\tB\t10\t1
                    4\tS\t30\t1
                    """;
            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills f"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join Fast")
                    .returns(expectedNoKey);

            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o LT JOIN fills f"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "Lt Join Fast")
                    .returns(expectedNoKey);

            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN (SELECT ts, side, q + 1 q1 FROM fills) f"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join\n")
                    .returns(expectedNoKey);

            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o LT JOIN (SELECT ts, side, q + 1 q1 FROM fills) f"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "Lt Join\n")
                    .returns(expectedNoKey);

            // Full-fat ASOF/LT join with a right-side non-key static SYMBOL column
            execute("CREATE TABLE fills_tag (ts TIMESTAMP, side SYMBOL, tag SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO fills_tag VALUES
                    ('2026-12-01T00:00:01.000000Z', 'B', 'B'),
                    ('2026-12-01T00:00:02.000000Z', 'S', 'S'),
                    ('2026-12-01T00:00:03.000000Z', 'B', 'B'),
                    ('2026-12-01T00:00:04.000000Z', 'S', 'S')
                    """);
            for (String join : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertQuery(String.format(windowJoinFast,
                        "SELECT o.ts ts, o.v, f.tag side2 FROM orders o " + join + " fills_tag f ON (o.sym = f.side)"))
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }

            // Filtered AsOf Join Fast (keyed and no-key)
            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN (SELECT * FROM fills WHERE q > 0) f ON (o.sym = f.side)"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join Fast")
                    .returns(expected);

            assertQuery(String.format(windowJoinFast,
                    "SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN (SELECT * FROM fills WHERE q > 0) f"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "AsOf Join Fast")
                    .returns(expectedNoKey);
        });
    }

    @Test
    public void testAsOfJoinDenseAndMemoizedAndIndexedWindowJoinMatchesNullKey() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            final String expected = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\t\t25\t2
                    4\tB\t10\t1
                    """;
            // Dense single-symbol ASOF join
            assertQuery("""
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM (SELECT /*+ asof_dense(o f) */ o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills f ON (o.sym = f.side)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "Dense Single Symbol")
                    .returns(expected);

            // Memoized ASOF join
            assertQuery("""
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM (SELECT /*+ asof_memoized(o f) */ o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills f ON (o.sym = f.side)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "Memoized")
                    .returns(expected);

            // Dense multi-column ASOF join
            execute("CREATE TABLE orders2 (sym SYMBOL, tag INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders2 VALUES
                    ('S', 1, 0, '2026-12-01T00:00:00.500000Z'),
                    ('B', 1, 1, '2026-12-01T00:00:01.500000Z'),
                    ('S', 1, 2, '2026-12-01T00:00:02.500000Z'),
                    ('X', 1, 3, '2026-12-01T00:00:03.500000Z'),
                    ('B', 1, 4, '2026-12-01T00:00:04.500000Z')
                    """);
            execute("CREATE TABLE fills2 (ts TIMESTAMP, side SYMBOL, tag INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO fills2 VALUES
                    ('2026-12-01T00:00:01.000000Z', 'B', 1),
                    ('2026-12-01T00:00:02.000000Z', 'S', 1),
                    ('2026-12-01T00:00:03.000000Z', 'B', 1),
                    ('2026-12-01T00:00:04.000000Z', 'S', 1)
                    """);
            assertQuery("""
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM (SELECT /*+ asof_dense(o f) */ o.ts ts, o.v, f.side side2 FROM orders2 o ASOF JOIN fills2 f ON (o.sym = f.side AND o.tag = f.tag)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "Dense")
                    .returns(expected);

            // Indexed ASOF join (indexed symbol column on slave)
            execute("CREATE TABLE fills_idx (ts TIMESTAMP, side SYMBOL INDEX, q DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO fills_idx SELECT * FROM fills");
            assertQuery("""
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM (SELECT /*+ asof_index(o f) */ o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills_idx f ON (o.sym = f.side)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join", "Indexed")
                    .returns(expected);
        });
    }

    @Test
    public void testEmptyRightTableProducesNullMatchInWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            execute("CREATE TABLE empty_fills (ts TIMESTAMP, side SYMBOL, q DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");

            final String expectedAllNull = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\t\t25\t2
                    2\t\t25\t2
                    3\t\t25\t2
                    4\t\t25\t2
                    """;
            final String sql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM (SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN empty_fills f ON (o.sym = f.side)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Window Fast Join")
                    .returns(expectedAllNull);

            assertQuery(sql)
                    .noLeakCheck()
                    .fullFatJoins()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expectedAllNull);
        });
    }

    @Test
    public void testOuterJoinAsSlaveOfAsOfJoinMatchesNullKey() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO probe VALUES
                    ('2026-12-01T00:00:01.000000Z', 1, NULL),
                    ('2026-12-01T00:00:02.000000Z', 2, 'B'),
                    ('2026-12-01T00:00:03.000000Z', 3, 'S'),
                    ('2026-12-01T00:00:04.000000Z', 4, NULL)
                    """);

            // The slave of the outer ASOF JOIN is itself an ASOF JOIN whose right-side symbol column
            // has NULL rows from unmatched orders (v=0 at :00.5 and v=3 at :03.5), while neither
            // orders.sym nor fills.side stores any NULL.
            // SymbolToSymbolJoinKeyMapping / StringToSymbolJoinKeyMapping / VarcharToSymbolJoinKeyMapping
            // must not short-circuit NULL probe keys.
            final String expected = """
                    id\tv\tside2
                    1\t0\t
                    2\t1\tB
                    3\t2\tS
                    4\t3\t
                    """;
            for (String type : new String[]{"SYMBOL", "STRING", "VARCHAR"}) {
                assertQuery("SELECT p.id, j.v, j.side2 " +
                        "FROM (SELECT ts, id, sym::" + type + " sym FROM probe) p " +
                        "ASOF JOIN (SELECT o.ts ts, o.v, f.side side2 FROM orders o ASOF JOIN fills f ON (o.sym = f.side)) j " +
                        "ON (p.sym = j.side2)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
            // Random-access outer-join slaves exercise AsOf Join Light's symbol join-key mappings.
            execute("CREATE TABLE lookup_ra (id INT, sym SYMBOL)");
            execute("INSERT INTO lookup_ra VALUES (1, 'B'), (2, 'S'), (4, 'B')");
            for (String type : new String[]{"SYMBOL", "STRING", "VARCHAR"}) {
                assertQuery("SELECT p.id, j.v, j.side2 " +
                        "FROM (SELECT ts, id, sym::" + type + " sym FROM probe) p " +
                        "ASOF JOIN ((SELECT o.ts ts, first(o.v) v, f.side side2 FROM orders o HORIZON JOIN fills f ON (o.sym = f.side) LIST (0s) AS h GROUP BY o.ts, f.side ORDER BY o.ts) TIMESTAMP(ts)) j " +
                        "ON (p.sym = j.side2)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("AsOf Join Light")
                        .returns(expected);

                assertQuery("SELECT p.id, j.v, j.side2 " +
                        "FROM (SELECT ts, id, sym::" + type + " sym FROM probe) p " +
                        "ASOF JOIN ((SELECT o.ts ts, sum(o.v) v, l.sym side2 FROM orders o LEFT JOIN lookup_ra l ON (o.v = l.id) GROUP BY o.ts, l.sym ORDER BY o.ts) TIMESTAMP(ts)) j " +
                        "ON (p.sym = j.side2)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("AsOf Join Light", "Async Hash Join Group By")
                        .returns(expected);
            }

            // Inner hash-join GROUP BY keeps build symbol containsNullValue() == false when build has no NULL.
            assertQuery("""
                    SELECT o.ts ts, o.sym osym, sum(o.v) v, l.sym side2
                    FROM orders o
                    JOIN lookup_ra l ON (o.v = l.id)
                    GROUP BY o.ts, o.sym, l.sym
                    ORDER BY o.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("Async Hash Join Group By")
                    .returns("""
                            ts\tosym\tv\tside2
                            2026-12-01T00:00:01.500000Z\tB\t1\tB
                            2026-12-01T00:00:02.500000Z\tS\t2\tS
                            2026-12-01T00:00:04.500000Z\tB\t4\tB
                            """);
        });
    }

    @Test
    public void testLeftRightFullSpliceAndHorizonOuterJoinsWindowJoinMatchesNullKey() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();

            // LEFT JOIN (hash light, full-fat, filtered, nested loop)
            execute("CREATE TABLE lookup (id INT, sym SYMBOL)");
            execute("INSERT INTO lookup VALUES (1, 'B'), (2, 'S'), (4, 'B')");
            final String expectedLeft = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\t\t25\t2
                    4\tB\t10\t1
                    """;
            final String leftSql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM orders o LEFT JOIN lookup l ON (o.v = l.id)) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            assertQuery(leftSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Hash Left Outer Join Light")
                    .returns(expectedLeft);

            assertQuery(leftSql)
                    .noLeakCheck()
                    .fullFatJoins()
                    .noRandomAccess()
                    .returns(expectedLeft);

            // Filtered LEFT JOIN (ON equality + extra predicate)
            final String leftFilteredSql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM orders o LEFT JOIN lookup l ON (o.v = l.id AND l.id < 4)) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            final String expectedLeftFiltered = """
                    v\tside2\tsx\tc
                    0\t\t25\t2
                    1\tB\t10\t1
                    2\tS\t30\t1
                    3\t\t25\t2
                    4\t\t25\t2
                    """;
            assertQuery(leftFilteredSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join")
                    .returns(expectedLeftFiltered);

            assertQuery(leftFilteredSql)
                    .noLeakCheck()
                    .fullFatJoins()
                    .noRandomAccess()
                    .returns(expectedLeftFiltered);

            // Nested loop LEFT JOIN (non-equi ON predicate)
            assertQuery("""
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM orders o LEFT JOIN lookup l ON (o.v >= l.id AND o.v <= l.id)) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Nested Loop Left Join")
                    .returns(expectedLeft);

            // RIGHT JOIN (left side nullable)
            final String rightSql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM lookup l RIGHT JOIN orders o ON (l.id = o.v) ORDER BY o.ts) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            assertQuery(rightSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join")
                    .returns(expectedLeft);

            assertQuery(rightSql)
                    .noLeakCheck()
                    .fullFatJoins()
                    .noRandomAccess()
                    .returns(expectedLeft);

            // Nested loop RIGHT JOIN (left side nullable, non-equi ON predicate)
            assertQuery("""
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM lookup l RIGHT JOIN orders o ON (l.id >= o.v AND l.id <= o.v) ORDER BY o.ts) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Nested Loop Right Join")
                    .returns(expectedLeft);

            // FULL OUTER JOIN (both sides nullable, including swapped light, filtered light, full-fat, nested loop)
            final String fullSql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM orders o FULL OUTER JOIN lookup l ON (o.v = l.id) ORDER BY o.ts) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            assertQuery(fullSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Hash Full Outer Join Light")
                    .returns(expectedLeft);

            assertQuery(fullSql)
                    .noLeakCheck()
                    .fullFatJoins()
                    .noRandomAccess()
                    .returns(expectedLeft);

            // Swapped FULL OUTER JOIN (master smaller than slave takes the swapped path in HashFullOuterJoinLightRecordCursor)
            final String fullSwappedSql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM lookup l FULL OUTER JOIN orders o ON (l.id = o.v) ORDER BY o.ts) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            assertQuery(fullSwappedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Hash Full Outer Join Light")
                    .returns(expectedLeft);

            final String fullFilteredSql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM orders o FULL OUTER JOIN lookup l ON (o.v = l.id AND l.id < 4) ORDER BY o.ts) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            assertQuery(fullFilteredSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Hash Full Outer Join Light")
                    .returns("""
                            v\tside2\tsx\tc
                            null\tB\tnull\t0
                            0\t\t25\t2
                            1\tB\t10\t1
                            2\tS\t30\t1
                            3\t\t25\t2
                            4\t\t25\t2
                            """);

            final String fullSwappedFilteredSql = """
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM lookup l FULL OUTER JOIN orders o ON (l.id = o.v AND l.id < 4) ORDER BY o.ts) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """;
            assertQuery(fullSwappedFilteredSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Hash Full Outer Join Light")
                    .returns("""
                            v\tside2\tsx\tc
                            null\tB\tnull\t0
                            0\t\t25\t2
                            1\tB\t10\t1
                            2\tS\t30\t1
                            3\t\t25\t2
                            4\t\t25\t2
                            """);

            // Nested loop FULL OUTER JOIN
            assertQuery("""
                    SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT o.ts ts, o.v, l.sym side2 FROM orders o FULL OUTER JOIN lookup l ON (o.v >= l.id AND o.v <= l.id) ORDER BY o.ts) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.side2 = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Nested Loop Full Join")
                    .returns(expectedLeft);

            // SPLICE JOIN: both left and right sides can be NULL
            execute("CREATE TABLE early_fills (ts TIMESTAMP, side SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO early_fills VALUES
                    ('2026-12-01T00:00:00.000000Z', 'B'),
                    ('2026-12-01T00:00:02.000000Z', 'S')
                    """);
            // Splice join with left side (orders.sym) NULL on first row (:00.0)
            assertQuery("""
                    SELECT x.ts, x.osym, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT coalesce(o.ts, f.ts) ts, o.sym osym FROM orders o SPLICE JOIN early_fills f) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.osym = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    LIMIT 2
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Splice Join")
                    .returns("""
                            ts\tosym\tsx\tc
                            2026-12-01T00:00:00.000000Z\t\t25\t2
                            2026-12-01T00:00:00.500000Z\tS\t30\t1
                            """);

            // Splice join with right side (fills.side) NULL on first row (:00.5)
            assertQuery("""
                    SELECT x.ts, x.fside, sum(m.x) sx, count(m.x) c
                    FROM ((SELECT coalesce(f.ts, o.ts) ts, f.side fside FROM orders o SPLICE JOIN fills f) TIMESTAMP(ts)) x
                    WINDOW JOIN marks m ON (x.fside = m.sym)
                    RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                    LIMIT 2
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("Window Fast Join", "Splice Join")
                    .returns("""
                            ts\tfside\tsx\tc
                            2026-12-01T00:00:00.500000Z\t\t25\t2
                            2026-12-01T00:00:01.000000Z\tB\t10\t1
                            """);

            // HORIZON JOIN (single-slave and multi-slave, serial and parallel)
            try {
                for (boolean parallel : new boolean[]{false, true}) {
                    node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, parallel);
                    assertQuery("""
                            SELECT x.v, x.osym, x.side2, sum(m.x) sx, count(m.x) c
                            FROM (
                                SELECT o.ts ts, o.v, o.sym osym, f.side side2
                                FROM orders o
                                HORIZON JOIN fills f ON (o.sym = f.side)
                                LIST (0s) AS h
                            ) x
                            WINDOW JOIN marks m ON (x.side2 = m.sym)
                            RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Window Fast Join")
                            .returns("""
                                    v\tosym\tside2\tsx\tc
                                    0\tS\t\t25\t2
                                    1\tB\tB\t10\t1
                                    2\tS\tS\t30\t1
                                    3\tX\t\t25\t2
                                    4\tB\tB\t10\t1
                                    """);

                    assertQuery("""
                            SELECT x.v, x.side2, sum(m.x) sx, count(m.x) c
                            FROM (
                                SELECT o.ts ts, o.v, f1.side side2, f2.side side3
                                FROM orders o
                                HORIZON JOIN fills f1 ON (o.sym = f1.side)
                                HORIZON JOIN fills f2 ON (o.sym = f2.side)
                                LIST (0s) AS h
                            ) x
                            WINDOW JOIN marks m ON (x.side2 = m.sym)
                            RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Window Fast Join")
                            .returns(expectedLeft);
                }
            } finally {
                node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, true);
            }
        });
    }

    @Test
    public void testOuterJoinSymbolTableContractAndIsolation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE left_t (ts TIMESTAMP, lsym SYMBOL NOCACHE, val INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO left_t VALUES
                    ('2026-12-01T00:00:00.500000Z', 'S', 0),
                    ('2026-12-01T00:00:01.500000Z', 'B', 1)
                    """);
            execute("CREATE TABLE right_t (ts TIMESTAMP, rsym SYMBOL NOCACHE, rval SYMBOL NOCACHE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO right_t VALUES
                    ('2026-12-01T00:00:01.000000Z', 'B', 'R1')
                    """);

            // Verify both borrowed getSymbolTable() and owned newSymbolTable():
            // - left_t.lsym (non-nullable side) keeps containsNullValue() == false
            // - right_t.rsym & right_t.rval (nullable side) report containsNullValue() == true
            // - repeated getSymbolTable() returns the same wrapper instance (no per-row allocation)
            // - re-opening the cached factory twice works cleanly with no leaks
            final String sql = "SELECT l.ts, l.lsym, r.rsym, r.rval FROM left_t l ASOF JOIN right_t r ON (l.lsym = r.rsym)";
            for (boolean fullFat : new boolean[]{false, true}) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    compiler.setFullFatJoins(fullFat);
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        for (int run = 0; run < 2; run++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                StaticSymbolTable leftTable = SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(1));
                                StaticSymbolTable rightKeyTable = SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(2));
                                StaticSymbolTable rightValTable = SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(3));

                                Assert.assertFalse("left side must not report NULL", leftTable.containsNullValue());
                                Assert.assertTrue("right key must report NULL", rightKeyTable.containsNullValue());
                                Assert.assertTrue("right non-key must report NULL", rightValTable.containsNullValue());

                                // Stable borrowed wrapper reference across repeated calls
                                Assert.assertSame(rightKeyTable, cursor.getSymbolTable(2));
                                Assert.assertSame(rightValTable, cursor.getSymbolTable(3));

                                // Verify delegation of keyOf, valueOf, valueBOf, valueOfOnce, count, generation
                                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, rightKeyTable.keyOf(null));
                                Assert.assertNull(rightKeyTable.valueOf(SymbolTable.VALUE_IS_NULL));
                                Assert.assertNull(rightKeyTable.valueBOf(SymbolTable.VALUE_IS_NULL));
                                Assert.assertNull(rightKeyTable.valueOfOnce(SymbolTable.VALUE_IS_NULL));
                                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, rightKeyTable.keyOf("absent"));
                                Assert.assertTrue(rightKeyTable.supportsKeyValueAccess());

                                int bKey = rightKeyTable.keyOf("B");
                                Assert.assertTrue(bKey >= 0);
                                Assert.assertEquals(bKey, rightKeyTable.keyOf("B", bKey));
                                TestUtils.assertEquals("B", rightKeyTable.valueOf(bKey));
                                TestUtils.assertEquals("B", rightKeyTable.valueBOf(bKey));
                                TestUtils.assertEquals("B", rightKeyTable.valueOfOnce(bKey));

                                // Closing a borrowed NullIncludingSymbolTable is a no-op and must not close the delegate
                                Misc.freeIfCloseable(rightKeyTable);
                                TestUtils.assertEquals("B", rightKeyTable.valueOf(bKey));

                                // Cloned tables via newSymbolTable() (both left non-nullable and right nullable sides)
                                SymbolTable clonedLeft = cursor.newSymbolTable(1);
                                SymbolTable clonedRightKey = cursor.newSymbolTable(2);
                                SymbolTable clonedRightVal = cursor.newSymbolTable(3);
                                try {
                                    StaticSymbolTable clonedLeftSt = SymbolJoinKeyMapping.toStaticSymbolTable(clonedLeft);
                                    StaticSymbolTable clonedKeySt = SymbolJoinKeyMapping.toStaticSymbolTable(clonedRightKey);
                                    StaticSymbolTable clonedValSt = SymbolJoinKeyMapping.toStaticSymbolTable(clonedRightVal);
                                    Assert.assertFalse(clonedLeftSt.containsNullValue());
                                    Assert.assertTrue(clonedKeySt.containsNullValue());
                                    Assert.assertTrue(clonedValSt.containsNullValue());
                                    Assert.assertEquals(rightKeyTable.getSymbolCount(), clonedKeySt.getSymbolCount());
                                    Assert.assertEquals(rightKeyTable.getSymbolTableGeneration(), clonedKeySt.getSymbolTableGeneration());
                                    TestUtils.assertEquals("B", clonedKeySt.valueOf(bKey));
                                    TestUtils.assertEquals("R1", clonedValSt.valueOf(clonedValSt.keyOf("R1")));
                                } finally {
                                    Misc.freeIfCloseable(clonedLeft);
                                    Misc.freeIfCloseable(clonedRightKey);
                                    Misc.freeIfCloseable(clonedRightVal);
                                }
                            }
                        }
                    }
                }
            }

            assertJoinNullFlags("SELECT l.lsym, r.rsym FROM left_t l LEFT JOIN right_t r ON (l.lsym = r.rsym)", 0, false, 1, true);
            assertJoinNullFlags("SELECT l.lsym, r.rsym FROM left_t l RIGHT JOIN right_t r ON (l.lsym = r.rsym)", 0, true, 1, false);
            assertJoinNullFlags("SELECT l.lsym, r.rsym FROM left_t l JOIN right_t r ON (l.lsym = r.rsym)", 0, false, 1, false);
            for (String fullJoinSql : new String[]{
                    "SELECT l.lsym, r.rsym FROM left_t l FULL OUTER JOIN right_t r ON (l.lsym = r.rsym)",
                    "SELECT r.rsym, l.lsym FROM right_t r FULL OUTER JOIN left_t l ON (r.rsym = l.lsym)",
                    "SELECT l.lsym, r.rsym FROM left_t l FULL OUTER JOIN right_t r ON (l.lsym = r.rsym AND l.val >= 0)",
                    "SELECT r.rsym, l.lsym FROM right_t r FULL OUTER JOIN left_t l ON (r.rsym = l.lsym AND l.val >= 0)",
            }) {
                assertJoinNullFlags(fullJoinSql, 0, true, 1, true);
            }
            assertJoinNullFlags(
                    "SELECT l.ts, l.lsym, r.rsym FROM left_t l HORIZON JOIN right_t r ON (l.lsym = r.rsym) LIST (0s) AS h",
                    1, false, 2, true
            );

            // Verify wrap / wrapOwned pass through null, non-static SymbolTable, and tables that
            // already contain NULL without adding a redundant wrapper.
            Assert.assertNull(NullIncludingSymbolTable.wrap(new ObjList<>(), 0, null));
            Assert.assertNull(NullIncludingSymbolTable.wrapOwned(null));

            execute("CREATE TABLE with_null (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO with_null VALUES ('2026-12-01T00:00:00.000000Z', NULL), ('2026-12-01T00:00:01.000000Z', 'B')");
            try (RecordCursorFactory factory = select("SELECT l.ts, r.s FROM left_t l ASOF JOIN with_null r ON (l.lsym = r.s)")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    SymbolTable st = cursor.getSymbolTable(1);
                    Assert.assertFalse("already-nullable table should not be wrapped", st instanceof NullIncludingSymbolTable);
                    Assert.assertTrue(((StaticSymbolTable) st).containsNullValue());
                    SymbolTable cloned = cursor.newSymbolTable(1);
                    try {
                        Assert.assertFalse("already-nullable clone should not be wrapped", cloned instanceof NullIncludingSymbolTable);
                        Assert.assertTrue(((StaticSymbolTable) cloned).containsNullValue());
                    } finally {
                        Misc.freeIfCloseable(cloned);
                    }
                }
            }

            // Dynamic (cast) right-side symbol is not static and stays unwrapped.
            try (RecordCursorFactory factory = select(
                    "SELECT l.ts, r.s FROM left_t l ASOF JOIN (SELECT ts, rsym::string::symbol s FROM right_t) r ON (l.lsym = r.s)"
            )) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    SymbolTable st = cursor.getSymbolTable(1);
                    Assert.assertFalse("non-static symbol should not be wrapped", st instanceof NullIncludingSymbolTable);
                    SymbolTable cloned = cursor.newSymbolTable(1);
                    try {
                        Assert.assertFalse("non-static clone should not be wrapped", cloned instanceof NullIncludingSymbolTable);
                    } finally {
                        Misc.freeIfCloseable(cloned);
                    }
                }
            }
        });
    }

    @Test
    public void testCachedFiltersOverOuterJoinAfterTruncate() throws Exception {
        assertMemoryLeak(() -> {
            StaticSymbolKeys.isResolutionCounterEnabled = true;
            try {
                for (boolean isWal : new boolean[]{false, true}) {
                    execute("DROP TABLE IF EXISTS a");
                    execute("DROP TABLE IF EXISTS b");
                    if (isWal) {
                        execute("CREATE TABLE a (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        execute("CREATE TABLE b (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    } else {
                        execute("CREATE TABLE a (id INT, ts TIMESTAMP)");
                        execute("CREATE TABLE b (id INT, sym SYMBOL, ts TIMESTAMP)");
                    }
                    execute("INSERT INTO a VALUES (1, '2026-12-01T00:00:01.000000Z'), (2, '2026-12-01T00:00:02.000000Z')");
                    if (isWal) {
                        drainWalQueue();
                    }

                    assertCachedFilterAfterTruncate("b", "SELECT a.id, b.sym FROM a LEFT JOIN b ON a.id = b.id WHERE b.sym IN ('x')", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", null, isWal, true);
                    assertCachedFilterAfterTruncate("b", "SELECT a.id, b.sym FROM a LEFT JOIN b ON a.id = b.id WHERE b.sym IN ('x') OR a.id > 100", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", null, isWal, true);
                    assertCachedFilterAfterTruncate("b", "SELECT a.id, b.sym FROM a LEFT JOIN b ON a.id = b.id WHERE b.sym NOT IN ('x')", "id\tsym\n2\ty\n", "id\tsym\n1\ty\n", null, isWal, true);
                    assertCachedFilterAfterTruncate("b", "SELECT a.id, b.sym FROM a LEFT JOIN b ON a.id = b.id WHERE b.sym ~ '^x$'", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", null, isWal, false);
                    assertCachedFilterAfterTruncate("b", "SELECT a.id, b.sym FROM a LEFT JOIN b ON a.id = b.id WHERE b.sym ~ $1", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", "^x$", isWal, false);
                    assertCachedFilterAfterTruncate("b", "SELECT a.id, b.sym FROM a LEFT JOIN b ON a.id = b.id WHERE b.sym LIKE $1", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", "x", isWal, false);
                    assertCachedFilterAfterTruncate("b", "SELECT a.id, b.sym FROM a LEFT JOIN b ON a.id = b.id WHERE b.sym ILIKE $1", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", "X", isWal, false);
                    assertCachedFilterAfterTruncate("b", "SELECT a.id, d.sym FROM a LEFT JOIN (SELECT id, sym, id + 1 x FROM b) d ON a.id = d.id WHERE d.sym IN ('x')", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", null, isWal, true);

                    execute("DROP TABLE IF EXISTS ta");
                    execute("DROP TABLE IF EXISTS tb");
                    final String walClause = isWal ? "WAL" : "BYPASS WAL";
                    execute("CREATE TABLE ta (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("CREATE TABLE tb (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO ta VALUES (1, '2026-12-01T00:00:01.000000Z'), (2, '2026-12-01T00:00:02.000000Z')");
                    if (isWal) {
                        drainWalQueue();
                    }

                    assertCachedFilterAfterTruncate("tb", "SELECT ta.id, tb.sym FROM ta ASOF JOIN tb WHERE tb.sym IN ('x')", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", null, isWal, true);
                    assertCachedFilterAfterTruncate("tb", "SELECT * FROM (SELECT ta.id, b.sym FROM ta HORIZON JOIN tb b LIST (0s) AS h) WHERE sym IN ('x')", "id\tsym\n1\tx\n", "id\tsym\n2\tx\n", null, isWal, true);
                }
            } finally {
                StaticSymbolKeys.isResolutionCounterEnabled = false;
            }
        });
    }

    @Test
    public void testNullIncludingSymbolTableWrapReplacesOnIdentityChange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (s SYMBOL)");
            execute("INSERT INTO t1 VALUES ('a'), ('b')");
            execute("CREATE TABLE t2 (s SYMBOL)");
            execute("INSERT INTO t2 VALUES ('b'), ('a')");
            execute("CREATE TABLE t_null (s SYMBOL)");
            execute("INSERT INTO t_null VALUES (NULL), ('a')");

            try (
                    RecordCursorFactory f1 = select("SELECT s FROM t1");
                    RecordCursorFactory f2 = select("SELECT s FROM t2");
                    RecordCursorFactory fNull = select("SELECT s FROM t_null");
                    RecordCursor c1 = f1.getCursor(sqlExecutionContext);
                    RecordCursor c2 = f2.getCursor(sqlExecutionContext);
                    RecordCursor cNull = fNull.getCursor(sqlExecutionContext)
            ) {
                final ObjList<NullIncludingSymbolTable> cache = new ObjList<>();
                final SymbolTable st1 = c1.getSymbolTable(0);
                final SymbolTable st2 = c2.getSymbolTable(0);
                final SymbolTable stNull = cNull.getSymbolTable(0);

                final SymbolTable w1 = NullIncludingSymbolTable.wrap(cache, 0, st1);
                Assert.assertTrue(w1 instanceof NullIncludingSymbolTable);
                Assert.assertSame(w1, NullIncludingSymbolTable.wrap(cache, 0, st1));

                final SymbolTable w2 = NullIncludingSymbolTable.wrap(cache, 0, st2);
                Assert.assertTrue(w2 instanceof NullIncludingSymbolTable);
                Assert.assertNotSame(w1, w2);
                Assert.assertSame(w2, NullIncludingSymbolTable.wrap(cache, 0, st2));

                final SymbolColumn col = new SymbolColumn(0, true);
                col.init(c2, sqlExecutionContext);
                final SymbolTable w3 = NullIncludingSymbolTable.wrap(cache, 0, col);
                Assert.assertTrue(w3 instanceof NullIncludingSymbolTable);
                Assert.assertNotSame(w2, w3);
                Assert.assertSame(w3, NullIncludingSymbolTable.wrap(cache, 0, col));

                Assert.assertSame(stNull, NullIncludingSymbolTable.wrap(cache, 0, stNull));
                final SymbolTable w4 = NullIncludingSymbolTable.wrap(cache, 0, col);
                Assert.assertNotSame(w3, w4);
            }
        });
    }

    private static void assertJoinNullFlags(
            String sql,
            int leftCol,
            boolean expectLeftNull,
            int rightCol,
            boolean expectRightNull
    ) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertEquals(expectLeftNull, SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(leftCol)).containsNullValue());
                Assert.assertEquals(expectRightNull, SymbolJoinKeyMapping.toStaticSymbolTable(cursor.getSymbolTable(rightCol)).containsNullValue());
                SymbolTable leftClone = cursor.newSymbolTable(leftCol);
                SymbolTable rightClone = cursor.newSymbolTable(rightCol);
                try {
                    Assert.assertEquals(expectLeftNull, SymbolJoinKeyMapping.toStaticSymbolTable(leftClone).containsNullValue());
                    Assert.assertEquals(expectRightNull, SymbolJoinKeyMapping.toStaticSymbolTable(rightClone).containsNullValue());
                } finally {
                    Misc.freeIfCloseable(leftClone);
                    Misc.freeIfCloseable(rightClone);
                }
            }
        }
    }

    private static void createTemporalTables() throws Exception {
        execute("CREATE TABLE quotes (timestamp TIMESTAMP, bid DOUBLE) TIMESTAMP(timestamp) PARTITION BY DAY");
        execute("""
                INSERT INTO quotes
                SELECT timestamp_sequence('2026-12-01T00:00:00.000000Z', 500_000), 100 + x
                FROM long_sequence(10)
                """);
        execute("CREATE TABLE fills (ts TIMESTAMP, side SYMBOL, q DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO fills VALUES
                ('2026-12-01T00:00:01.000000Z', 'B', 1.0),
                ('2026-12-01T00:00:02.000000Z', 'S', 2.0),
                ('2026-12-01T00:00:03.000000Z', 'B', 3.0),
                ('2026-12-01T00:00:04.000000Z', 'S', 4.0)
                """);
        execute("CREATE TABLE orders (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO orders VALUES
                ('S', 0, '2026-12-01T00:00:00.500000Z'),
                ('B', 1, '2026-12-01T00:00:01.500000Z'),
                ('S', 2, '2026-12-01T00:00:02.500000Z'),
                ('X', 3, '2026-12-01T00:00:03.500000Z'),
                ('B', 4, '2026-12-01T00:00:04.500000Z')
                """);
        execute("CREATE TABLE marks (sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO marks VALUES
                ('B', 10, '2026-12-01T00:00:00.000000Z'),
                (NULL, 20, '2026-12-01T00:00:00.000000Z'),
                ('S', 30, '2026-12-01T00:00:00.000000Z'),
                ('X', 40, '2026-12-01T00:00:00.000000Z'),
                (NULL, 5, '2026-12-01T00:00:01.000000Z')
                """);
    }

    private void assertCachedFilterAfterTruncate(
            String rightTable,
            String sql,
            String expectedBefore,
            String expectedAfter,
            String bindParam,
            boolean isWal,
            boolean isStaticKeySet
    ) throws Exception {
        execute("TRUNCATE TABLE " + rightTable);
        execute("INSERT INTO " + rightTable + " VALUES (1, 'x', '2026-12-01T00:00:01.000000Z'), (2, 'y', '2026-12-01T00:00:02.000000Z')");
        if (isWal) {
            drainWalQueue();
        }

        bindVariableService.clear();
        if (bindParam != null) {
            bindVariableService.setStr(0, bindParam);
        }
        try (RecordCursorFactory factory = select(sql)) {
            StaticSymbolKeys.testResolutions.set(0);
            assertFactoryCursor(expectedBefore, factory);
            assertFactoryCursor(expectedBefore, factory);
            if (isStaticKeySet) {
                Assert.assertEquals("isWal=" + isWal + ": " + sql, 1, StaticSymbolKeys.testResolutions.get());
            }

            execute("TRUNCATE TABLE " + rightTable);
            execute("INSERT INTO " + rightTable + " VALUES (1, 'y', '2026-12-01T00:00:01.000000Z'), (2, 'x', '2026-12-01T00:00:02.000000Z')");
            if (isWal) {
                drainWalQueue();
            }

            assertFactoryCursor(expectedAfter, factory);
            assertFactoryCursor(expectedAfter, factory);
            if (isStaticKeySet) {
                Assert.assertEquals("isWal=" + isWal + ": " + sql, 2, StaticSymbolKeys.testResolutions.get());
            }
        }
    }

    private void assertFactoryCursor(String expected, RecordCursorFactory factory) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            assertCursor(expected, cursor, factory.getMetadata(), true);
        }
    }
}
