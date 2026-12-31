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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The place_group_by hint, {@code place_group_by(t ...)} in the hint comment of a SELECT: the batch engine groups the
 * rows of the tables it names before the join reads them, and the GROUP BY above merges the partial groups. The hint
 * never changes a result, so each query runs on the batch engine without the hint and with the hint (plus explicit
 * independently computed expectations on representative cases); the plan then has a GROUP BY under its join, or a note
 * that says why it has none.
 */
public class PlaceGroupByHintTest extends AbstractBatchPlanTest {
    private static final String AGGREGATES = "count(*) c, count(f.i) ci, sum(f.i) si, sum(f.l) sl, sum(f.f) sf, sum(f.d) sd, sum(f.dc) sdc,"
            + " min(f.d) mind, max(f.l) maxl, min(f.v) minv, max(f.ts) maxts, avg(f.i) ai, avg(f.l) al, avg(f.f) af, avg(f.d) ad";
    private static final String NOT_NULL_AGGREGATES = "sum(f.b) sb, sum(f.s) ss, min(f.s) mins, avg(f.s) avgs, count(f.s) cs";
    private static final String NO_GROUP_BY = "no GROUP BY reads the rows of the join directly";
    private static final String OTHER_TABLE = "an aggregate reads a table that it does not name";
    private static final String UNSPLIT = "an aggregate does not split in two";
    private static final String VOLATILE_INPUT = "an input or a condition may give other values when the join reads it again";

    @Test
    public void testAggregatesOfOtherTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // min and max read a repeated value once; a sum or a count of another table's column needs each joined row
            assertFollowed("f", " d.name, min(d.w) mn, max(d.w) mx, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name");
            assertFollowed("f", " d.name, max(d.w + f.i) mx, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name");
            assertIgnored("f", " d.name, sum(d.w) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name", OTHER_TABLE);
            assertIgnored("f", " d.name, count(d.w) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name", OTHER_TABLE);
            assertIgnored("f", " d.name, avg(d.w) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name", OTHER_TABLE);
            assertIgnored("f", " d.name, sum(d.w * f.l) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name", OTHER_TABLE);
            // the other way round, the hint names the table whose rows repeat
            assertFollowed("d", " f.g, sum(d.w) s, count(*) c FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.g");
        });
    }

    @Test
    public void testDuplicateJoinKeysByHand() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT, v LONG)");
            execute("CREATE TABLE c (k INT, n VARCHAR)");
            execute("INSERT INTO o VALUES (1, 10), (1, 5), (1, NULL), (2, 7), (3, 100), (NULL, 1), (NULL, 2)");
            execute("INSERT INTO c VALUES (1, 'x'), (1, 'x'), (1, 'y'), (2, 'y'), (4, 'z'), (NULL, 'w')");
            assertFollowed("o", " c.n, sum(o.v) s, count(o.v) cv, count(*) c, min(o.v) mn, max(o.v) mx, avg(o.v) a FROM c JOIN o ON c.k = o.k ORDER BY n", """
                    n	s	cv	c	mn	mx	a
                    w	3	2	2	1	2	1.5
                    x	30	4	6	5	10	7.5
                    y	22	3	4	5	10	7.333333333333333
                    """);
            assertFollowed("o", " c.n, sum(o.v) s, count(o.v) cv, count(*) c, min(o.v) mn, max(o.v) mx, avg(o.v) a FROM c LEFT JOIN o ON c.k = o.k ORDER BY n", """
                    n	s	cv	c	mn	mx	a
                    w	3	2	2	1	2	1.5
                    x	30	4	6	5	10	7.5
                    y	22	3	4	5	10	7.333333333333333
                    z	null	0	1	null	null	null
                    """);
        });
    }

    @Test
    public void testFallibleConditions() throws Exception {
        // the join of x drops the row of y whose z is 0, which the group of y and w would divide by
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, k INT)");
            execute("CREATE TABLE y (k INT, m INT, z DECIMAL(10, 2))");
            execute("CREATE TABLE w (m INT)");
            execute("INSERT INTO x VALUES (1, 1), (2, 2)");
            execute("INSERT INTO y VALUES (1, 1, 4.00m), (2, 1, 0.50m), (3, 1, 0.00m)");
            execute("INSERT INTO w VALUES (1), (2)");
            final String select = " x.id, count(*) c FROM x JOIN y ON x.k = y.k JOIN w ON w.m = y.m WHERE w.m / y.z > 1 GROUP BY x.id";
            final String reason = "a condition may fail on rows that the order of the query drops first";
            assertIgnored("y w", select, reason);
            // the group of the first two inputs reads the rows that the query joins anyway
            assertFollowed("x y", select + " ORDER BY x.id");
            assertFollowed("w y", select.replace("w.m / y.z > 1", "w.m = 1") + " ORDER BY x.id");
            TestUtils.assertEquals("id\tc\n2\t1\n", rows(QueryEngine.BATCH, "SELECT /*+ place_group_by(y w) */" + select));
        });
    }

    @Test
    public void testFilterPredicates() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String join : new String[]{"fact f JOIN dim d", "dim d LEFT JOIN fact f", "dim d FULL JOIN fact f"}) {
                // a predicate over the table filters the partial groups, one over another table the merged ones
                assertFollowed("f", " d.name, sum(f.l) FILTER (WHERE f.g = 1) s, count(f.i) FILTER (WHERE f.g = 1) c, avg(f.i) FILTER (WHERE f.g > 0) a,"
                        + " max(f.d) FILTER (WHERE f.i > 4) m FROM " + join + " ON f.k = d.k ORDER BY d.name");
                assertFollowed("f", " f.g, sum(f.l) FILTER (WHERE d.w > 9) s, count(f.i) FILTER (WHERE d.w > 9) c, avg(f.i) FILTER (WHERE d.w > 9) a,"
                        + " min(f.d) FILTER (WHERE d.w > 9) m FROM " + join + " ON f.k = d.k ORDER BY f.g");
                assertFollowed("f", " d.name, count(*) FILTER (WHERE f.g = 1) c1, count(*) FILTER (WHERE f.i IS NULL) c2, count(*) FILTER (WHERE d.w > 9) c3,"
                        + " count(*) FILTER (WHERE d.w > f.i) c4, sum(f.l) FILTER (WHERE d.w > f.i) s FROM " + join + " ON f.k = d.k ORDER BY d.name");
            }
        });
    }

    @Test
    public void testGroupingSets() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = " d.name, f.g, count(*) c, sum(f.l) s, avg(f.i) a, count(f.i) ci FROM dim d LEFT JOIN fact f ON f.k = d.k";
            assertFollowed("f", select + " GROUP BY ROLLUP (d.name, f.g) ORDER BY 1, 2, 3, 4");
            assertFollowed("f", select + " GROUP BY CUBE (d.name, f.g) ORDER BY 1, 2, 3, 4");
            assertFollowed("f", select + " WHERE d.w > 1_000 GROUP BY GROUPING SETS ((d.name), (f.g), ()) ORDER BY 1, 2, 3, 4");
        });
    }

    @Test
    public void testIgnoredAggregates() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String from = " FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name";
            assertIgnored("f", " d.name, count(DISTINCT f.i) c, sum(f.l) s" + from, UNSPLIT);
            assertIgnored("f", " d.name, count_distinct(f.i) c" + from, UNSPLIT);
            assertIgnored("f", " d.name, round(stddev(f.d), 6) c" + from, UNSPLIT);
            assertIgnored("f", " d.name, avg(f.dc) c" + from, UNSPLIT);
            assertFollowed("f", " d.name, sum(f.v::INT) c" + from);
            assertIgnored("f", " d.name, sum(f.dc / f.id) c" + from, "an aggregate may fail on rows that the joins drop");
            assertIgnoredNote("f", " d.name, first(f.i) c" + from, UNSPLIT);
            assertIgnoredNote("f", " d.name, sum(rnd_double()) c" + from, VOLATILE_INPUT);
            // the NULL of a SHORT is its zero, so the aggregates read a value from a NULL-extended row
            assertIgnored("f", " d.name, count(f.s) c FROM dim d LEFT JOIN fact f ON f.k = d.k ORDER BY d.name", null);
            final String nullValue = "an aggregate has a value over the NULLs of an outer join";
            assertIgnored("f", " d.name, sum(coalesce(f.i, 5)) c FROM dim d LEFT JOIN fact f ON f.k = d.k ORDER BY d.name", nullValue);
            assertIgnored("f", " d.name, sum(1) c FROM dim d LEFT JOIN fact f ON f.k = d.k ORDER BY d.name", null);
            assertFollowed("f", " d.name, sum(coalesce(f.i, 5)) c FROM fact f LEFT JOIN dim d ON f.k = d.k ORDER BY d.name");
        });
    }

    @Test
    public void testIgnoredQueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertIgnored("f", " f.id, d.w FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.id, d.w", NO_GROUP_BY);
            assertIgnored("f", " id, rank() OVER (ORDER BY id) r FROM (SELECT f.id FROM fact f JOIN dim d ON f.k = d.k) ORDER BY id, r", NO_GROUP_BY);
            assertIgnored("f d", " d.name, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name", "it names every input of the join");
            assertIgnored("f", " d.name, sum(f.l) s FROM fact f CROSS JOIN dim d ORDER BY d.name", "the joins and the GROUP BY read no column of its tables");
            assertIgnored("f", " f.ts, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k SAMPLE BY 1h ORDER BY f.ts", "a SAMPLE BY merges no partial aggregates");
            assertIgnored("f", " d.name, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k ASOF JOIN quotes q ORDER BY d.name",
                    "a join with an ASOF, LT, SPLICE, UNNEST, RIGHT or FULL step joins no tables on their own");
            assertIgnored("x", " d.name, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name", "no join has a different input for each name");
            // the condition of the join reads a column on which no partial aggregation keys
            execute("CREATE TABLE raw AS (SELECT x::INT k, rnd_bin(4, 12, 0) b, ARRAY[x::DOUBLE, 1.0] a FROM long_sequence(20))");
            for (String condition : new String[]{"length(f.b) > d.w", "f.a[1] > d.w"}) {
                assertIgnored("f", " d.name, count(*) c FROM raw f JOIN dim d ON f.k = d.k AND " + condition + " ORDER BY d.name",
                        "the joins read a column of its tables that no GROUP BY keys on");
            }
            assertIgnored("f d", " sum(f.l) s, count(*) c FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON t.g = f.g WHERE rnd_double() < 2", VOLATILE_INPUT);
        });
    }

    @Test
    public void testJoinKinds() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                for (String on : new String[]{"f.k = d.k", "f.k = d.k AND f.g < d.w", "f.k = d.k AND f.i > d.w", "f.k = d.k AND f.g = 1"}) {
                    assertFollowed("f", " d.name, " + AGGREGATES + " FROM fact f " + join + " dim d ON " + on + " ORDER BY d.name");
                    assertFollowed("f", " d.name, " + AGGREGATES + " FROM dim d " + join + " fact f ON " + on + " ORDER BY d.name");
                    assertFollowed("f", " " + AGGREGATES + " FROM dim d " + join + " fact f ON " + on);
                }
            }
            assertFollowed("f", " d.name, " + NOT_NULL_AGGREGATES + " FROM fact f JOIN dim d ON f.k = d.k ORDER BY d.name");
            assertFollowed("f", " d.name, " + NOT_NULL_AGGREGATES + " FROM fact f LEFT JOIN dim d ON f.k = d.k ORDER BY d.name");
        });
    }

    @Test
    public void testKeyTypes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the partial groups key on whatever the query reads of the table
            for (String key : new String[]{"b", "s", "i", "l", "f", "d", "dc", "v", "sym", "ts", "str", "ch", "u", "ip", "flag", "dt", "geo", "l256"}) {
                assertFollowed("f", " f." + key + ", sum(f.id) s, count(*) c FROM fact f JOIN dim d ON f.k = d.k ORDER BY f." + key + ", s, c");
            }
            assertFollowed("f", " f.g + d.w e, length(f.v) n, sum(f.id) s FROM fact f JOIN dim d ON f.k = d.k ORDER BY e, n");
        });
    }

    @Test
    public void testNoRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertFollowed("f", " " + AGGREGATES + " FROM fact f JOIN dim d ON f.k = d.k WHERE f.id < 0");
            assertFollowed("f", " d.name, " + AGGREGATES + " FROM fact f JOIN dim d ON f.k = d.k WHERE f.id < 0 ORDER BY d.name",
                    "name\tc\tci\tsi\tsl\tsf\tsd\tsdc\tmind\tmaxl\tminv\tmaxts\tai\tal\taf\tad\n");
            assertFollowed("f", " d.name, " + AGGREGATES + " FROM dim d LEFT JOIN (SELECT * FROM fact WHERE id < 0) f ON f.k = d.k ORDER BY d.name");
            assertFollowed("f", " count(*) c, count(f.i) ci, sum(f.i) s FROM fact f JOIN dim d ON f.k = d.k WHERE d.w > 1_000",
                    "c\tci\ts\n0\t0\tnull\n");
        });
    }

    @Test
    public void testPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertBatchPlan("SELECT /*+ place_group_by(f) */ d.name, sum(f.l) s, count(*) c, avg(f.i) a FROM dim d JOIN fact f ON f.k = d.k", """
                    -----------------------------------------------
                    | Id | Operation            | Table | Workers |
                    -----------------------------------------------
                    |  0 | Projection           |       |       1 |
                    |  1 | └─Group By           |       |       1 |
                    |* 2 |   └─Hash Join        |       |       1 |
                    |  3 |     ├─Table Scan     | dim   |       1 |
                    |  4 |     └─Hash Build     |       |       1 |
                    |  5 |       └─Group By     |       |       1 |
                    |  6 |         └─Table Scan | fact  |       1 |
                    -----------------------------------------------
                    
                      0 - columns: [name, s, c, a / sum::DOUBLE AS a]
                      1 - keys: [d.name]
                          values: [sum(f.sum) AS s, sum(f.count) AS c, sum(f.sum1) AS a, sum(f.count1)]
                      2 - condition: d.k = f.k
                      5 - keys: [f.k]
                          values: [sum(l), count(), sum(i::DOUBLE) AS sum1, count(i::DOUBLE) AS count1]
                    """);
        });
    }

    @Test
    public void testSeveralTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String from = " FROM dim d JOIN fact f ON f.k = d.k JOIN tag t ON t.g = f.g";
            assertFollowed("f t", " d.name, sum(f.l) s, count(*) c, count(t.t) ct, max(t.t) mt, sum(f.l * t.p) x" + from + " ORDER BY d.name");
            assertFollowed("t f", " d.name, t.t, sum(f.l) s, count(*) c" + from + " ORDER BY d.name, t.t");
            assertFollowed("f", " d.name, t.t, sum(f.l) s, count(*) c" + from + " ORDER BY d.name, t.t");
            assertFollowed("d", " t.t, count(*) c, max(d.w) m, sum(d.w) s" + from + " ORDER BY t.t");
            assertFollowed("t", " d.name, count(*) c, count(t.t) ct" + from + " ORDER BY d.name");
            // the NULL group of a row that the first LEFT JOIN extends matches a NULL of tag, so the second one cannot join first
            assertIgnored("f t", " d.name, sum(f.l) s, count(*) c, count(t.t) ct FROM dim d LEFT JOIN fact f ON f.k = d.k LEFT JOIN tag t ON t.g = f.g ORDER BY d.name",
                    "the joins do not allow this order");
            // the leading hint says which tables join first
            assertHinted("leading(d (f t)) place_group_by(f t)", " d.name, sum(f.l) s, count(t.t) ct" + from + " ORDER BY d.name", null, 1);
            assertHinted("leading(d (f t)) place_group_by(f)", " d.name, sum(f.l) s, count(*) ct" + from + " ORDER BY d.name", null, 1);
            assertHinted("leading(d f t) place_group_by(f t)", " d.name, sum(f.l) s, count(t.t) ct" + from + " ORDER BY d.name", null, 1);
            assertHinted("leading(f d t) place_group_by(f t)", " d.name, sum(f.l) s, count(t.t) ct" + from + " ORDER BY d.name",
                    "place_group_by(f t) ignored: the leading hint does not join its tables on their own", 0);
        });
    }

    @Test
    public void testSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String grouped = " d.name, sum(f.l) s, count(*) c FROM fact f JOIN dim d ON f.k = d.k";
            final String hinted = "SELECT /*+ place_group_by(f) */" + grouped;
            assertStatement("SELECT name, c, s FROM (" + hinted + ") WHERE c > 40 ORDER BY name", null, 1);
            // the statement computes the CTE once, with one GROUP BY below its join, which is below that of the statement
            assertStatement("WITH g AS (" + hinted + ") SELECT a.name, a.s, b.c FROM g a JOIN g b ON a.name = b.name ORDER BY a.name", null, 2);
            assertStatement(hinted + " UNION ALL " + hinted.replace("sum(f.l)", "max(f.l)") + " ORDER BY name, s", null, 2);
            // the ANTI join of the EXCEPT is above the GROUP BY of each branch and the one that the hint places
            assertStatement(hinted + " EXCEPT SELECT" + grouped + " WHERE f.k = 1 ORDER BY name", null, 3);
            execute("CREATE VIEW gv AS (" + hinted + ")");
            assertStatement("SELECT * FROM gv ORDER BY name", null, 1);
            assertSameBatchRows("SELECT" + grouped + " ORDER BY name", "SELECT * FROM gv ORDER BY name");
            TestUtils.assertEquals("""
                    name\ts\tc
                    \t1626\t39
                    a\t3044\t78
                    b\t4770\t117
                    c\t1135\t27
                    """, batchRows("SELECT * FROM gv ORDER BY name"));
            // the hint of a SELECT applies to the joins of the SELECTs in it
            assertStatement("SELECT /*+ place_group_by(f) */ * FROM (SELECT" + grouped + ") ORDER BY name", null, 1);
            // a GROUP BY reads the join through the projection and the condition of a derived table
            assertStatement("SELECT /*+ place_group_by(f) */ n, sum(x) s, count(*) c FROM (SELECT d.name || '-' n, f.l + 1 x, d.w w, f.g FROM fact f"
                    + " JOIN dim d ON f.k = d.k) WHERE w > g ORDER BY n", null, 1);
            assertFollowed("f", grouped + " WHERE f.i > 3 AND d.w < 25 GROUP BY d.name HAVING sum(f.l) > 10 ORDER BY s DESC LIMIT 2");
            assertFollowed("f", grouped + " WHERE EXISTS (SELECT 1 FROM tag t WHERE t.g = f.g) ORDER BY d.name");
            assertFollowed("f d", " t.p, count(*) c FROM tag t JOIN fact f ON f.g = t.g JOIN dim d ON f.k = d.k WHERE EXISTS (SELECT 1 FROM dim e WHERE e.w = t.p + f.i) GROUP BY t.p ORDER BY t.p");
            assertFollowed("f", grouped + " WHERE f.g NOT IN (SELECT g FROM tag WHERE p > 2) ORDER BY d.name");
            assertFollowed("f", " d.name, sum(f.l) + count(*) x, sum(f.i) * 2 y FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name ORDER BY x, d.name");
            assertFollowed("f", " DISTINCT d.name FROM fact f JOIN dim d ON f.k = d.k ORDER BY name");
            assertStatement("SELECT /*+ place_group_by(\"my f\") */ d.name, sum(\"my f\".l) s FROM fact \"my f\" JOIN dim d ON \"my f\".k = d.k ORDER BY name", null, 1);
            assertStatement("SELECT /*+ PLACE_GROUP_BY(FACT) */ dim.name, sum(fact.l) s FROM fact JOIN dim ON fact.k = dim.k ORDER BY name", null, 1);
            assertStatement("SELECT name, s FROM dim LEFT JOIN (SELECT /*+ place_group_by(f) */ d.k, sum(f.l) s FROM fact f JOIN dim d ON f.k = d.k) j ON dim.k = j.k"
                    + " ORDER BY name, s", null, 2);
            assertStatement("SELECT name FROM dim WHERE w < (SELECT /*+ place_group_by(f) */ avg(f.l) FROM fact f JOIN tag t ON f.g = t.g) ORDER BY name", null, 1);
        });
    }

    @Test
    public void testVolatileExpressions() throws Exception {
        // what the query evaluates for each joined row, the merge would evaluate for each partial group
        assertMemoryLeak(() -> {
            createTables();
            final String join = " FROM fact f JOIN dim d ON f.k = d.k";
            assertIgnored("f", " d.name, count(*) c" + join + " WHERE rnd_double() < 2 ORDER BY d.name", VOLATILE_INPUT);
            assertIgnored("f", " d.name, count(*) c" + join + " AND f.g + rnd_double() < d.w + 100 ORDER BY d.name", VOLATILE_INPUT);
            assertIgnored("f", " d.name, count(*) c FROM fact f LEFT JOIN dim d ON f.k = d.k AND rnd_double() < 2 ORDER BY d.name", VOLATILE_INPUT);
            assertIgnored("f", " d.name, rnd_double() < 2 r, count(*) c" + join + " ORDER BY d.name", VOLATILE_INPUT);
            assertIgnored("f", " n, r, count(*) c FROM (SELECT d.name n, rnd_double() < 2 r, f.g" + join + ") ORDER BY n", VOLATILE_INPUT);
            for (String aggregate : new String[]{"max(f.g + rnd_double()) > 9", "sum(f.l) FILTER (WHERE rnd_double() < d.w + 9)", "count(*) FILTER (WHERE rnd_double() < 2)"}) {
                assertIgnored("f", " d.name, " + aggregate + " a" + join + " ORDER BY d.name", VOLATILE_INPUT);
            }
            assertIgnored("f", " n, max(r) > 9 a FROM (SELECT d.name n, f.g + d.w * 0 + rnd_double() r" + join + ") ORDER BY n", VOLATILE_INPUT);
            // the query reads no volatile column of the derived table, or one that a table computes below the join
            assertFollowed("f", " n, sum(l) s FROM (SELECT d.name n, rnd_double() < 2 r, f.l" + join + ") ORDER BY n");
            assertFollowed("f", " d.name, d.r, count(*) c FROM fact f JOIN (SELECT k, name, rnd_double() < 2 r FROM dim) d ON f.k = d.k ORDER BY d.name");
            assertFollowed("f", " d.name, count(*) c" + join + " WHERE f.ts < now() ORDER BY d.name");
        });
    }

    @Test
    public void testVolatileAndObservedFilterAboveJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String join = " FROM fact f JOIN dim d ON f.k = d.k";
            // Volatile FILTER referencing outer table must stay unsplit (never clone rnd_boolean onto avg's sum and count)
            for (String aggregate : new String[]{
                    "avg(f.i) FILTER (WHERE d.w > 0 AND rnd_boolean())",
                    "sum(f.l) FILTER (WHERE d.w > 0 AND rnd_boolean())",
                    "count(*) FILTER (WHERE d.w > 0 AND rnd_boolean())"
            }) {
                final String select = " d.name, " + aggregate + " a" + join + " GROUP BY d.name ORDER BY d.name";
                assertIgnoredNote("f", select, VOLATILE_INPUT);
                final String plan = explain(QueryEngine.BATCH, "SELECT /*+ place_group_by(f) */" + select);
                Assert.assertEquals(plan, 0, groupingsUnderJoins(plan));
                final String output = rows(QueryEngine.BATCH, "SELECT /*+ place_group_by(f) */" + select);
                TestUtils.assertNotContains(output, "Infinity");
                TestUtils.assertNotContains(output, "NaN");
            }
            // Observed (!canReadAhead()) FILTER referencing outer table must also stay unsplit and run once per joined row
            final AtomicInteger calls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "obs_filter(I)";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            calls.incrementAndGet();
                            return arg.getInt(rec) > 0;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_filter", descriptors);
            try {
                final String select = " d.name, avg(f.i) FILTER (WHERE obs_filter(d.w)) a"
                        + join + " GROUP BY d.name ORDER BY d.name";
                calls.set(0);
                final String expected = batchRows("SELECT" + select);
                final int plainCalls = calls.get();
                Assert.assertEquals(261, plainCalls);
                TestUtils.assertEquals("""
                        name\ta
                        \t4.366666666666666
                        a\t5.913793103448276
                        b\t6.344827586206897
                        c\t4.142857142857143
                        """, expected);
                assertIgnoredNote("f", select, VOLATILE_INPUT);
                final String plan = explain(QueryEngine.BATCH, "SELECT /*+ place_group_by(f) */" + select);
                Assert.assertEquals(plan, 0, groupingsUnderJoins(plan));
                calls.set(0);
                final String actual = batchRows("SELECT /*+ place_group_by(f) */" + select);
                TestUtils.assertEquals(expected, actual);
                Assert.assertEquals(plainCalls, calls.get());
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_filter");
            }
        });
    }

    private static void createTables() throws SqlException {
        createFactTables();
        execute("CREATE TABLE quotes (ts TIMESTAMP, p DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO quotes VALUES (0, 1.5), (3_600_000_000, 2.5)");
    }

    /**
     * How many GROUP BYs of the plan have a join above them.
     */
    private static int groupingsUnderJoins(String plan) {
        int count = 0;
        int joinDepth = Integer.MAX_VALUE;
        for (String line : plan.split("\n")) {
            final String[] cells = line.split("\\|");
            if (cells.length != 5) {
                continue;
            }
            final String operation = cells[2];
            final String name = operation.replaceAll("[└├─│]", "").strip();
            final int depth = operation.indexOf(name);
            if (depth <= joinDepth) {
                joinDepth = Integer.MAX_VALUE;
            }
            if (name.endsWith("Join")) {
                joinDepth = Math.min(joinDepth, depth);
            } else if (joinDepth < depth && (name.equals("Group By") || name.equals("Stream Group By"))) {
                count++;
            }
        }
        return count;
    }

    private void assertFollowed(String names, String select) throws Exception {
        assertHinted("place_group_by(" + names + ")", select, null, 1);
    }

    private void assertFollowed(String names, String select, String expectedRows) throws Exception {
        assertFollowed(names, select);
        TestUtils.assertEquals(expectedRows, batchRows("SELECT /*+ place_group_by(" + names + ") */" + select));
    }

    private void assertHinted(String hint, String select, String note, int groupingCount) throws Exception {
        assertStatement("SELECT /*+ " + hint + " */" + select, note, groupingCount);
    }

    /**
     * Asserts that the batch engine ignores the hint, for the reason, null for any.
     */
    private void assertIgnored(String names, String select, String reason) throws Exception {
        assertHinted("place_group_by(" + names + ")", select, "place_group_by(" + names + ") ignored: " + (reason == null ? "" : reason), 0);
    }

    private void assertIgnoredNote(String names, String select, String reason) throws Exception {
        TestUtils.assertContains(explain(QueryEngine.BATCH, "SELECT /*+ place_group_by(" + names + ") */" + select),
                "place_group_by(" + names + ") ignored: " + reason);
    }

    /**
     * Asserts that the batch engine returns the same rows for the hinted statement as for the unhinted statement, and
     * that its plan has the note about an ignored hint, none when null, and that many GROUP BYs under joins.
     */
    private void assertStatement(String sql, String note, int groupingCount) throws Exception {
        final String expected = batchRows(withoutHints(sql));
        final String plan = explain(QueryEngine.BATCH, sql);
        if (note == null) {
            Assert.assertFalse(sql + '\n' + plan, plan.contains(" ignored: "));
        } else {
            Assert.assertTrue(sql + '\n' + plan, plan.contains(note));
        }
        Assert.assertEquals(sql + '\n' + plan, groupingCount, groupingsUnderJoins(plan));
        TestUtils.assertEquals(sql, expected, batchRows(sql));
        Assert.assertTrue(sql, expected.indexOf('\n') > 0);
    }
}
