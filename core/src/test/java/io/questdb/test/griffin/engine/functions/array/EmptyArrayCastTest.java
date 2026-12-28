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

package io.questdb.test.griffin.engine.functions.array;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.griffin.QueryEngine;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * An untyped empty array literal, {@code ARRAY[]}, takes its type from a cast, {@code ARRAY[]::DOUBLE[]}, or from the
 * expression it sits in. Every reader of the typed array must see one stride per dimension: a memoizer and the
 * functions that derive a view of an array (transpose, flatten, slices, subscripts, broadcasts, matmul) read them.
 * <p>
 * Each query runs on both engines against rows written out by hand, and against a reference table that stores the
 * empty arrays in its columns, so that no typed empty array literal produces them. The dimensionality of an array is
 * part of its type, so it cannot change from row to row; the shapes do: two-element, empty, NULL, three-element and
 * stored-empty values alternate.
 */
public class EmptyArrayCastTest extends AbstractCairoTest {
    // even rows read the typed empty array literal, odd rows read the column
    private static final String E1 = "CASE WHEN n % 2 = 0 THEN ARRAY[]::DOUBLE[] ELSE a END";
    private static final String E2 = "CASE WHEN n % 2 = 0 THEN ARRAY[]::DOUBLE[][] ELSE m END";
    private static final String E3 = "CASE WHEN n % 2 = 0 THEN CAST(ARRAY[] AS DOUBLE[][][]) ELSE c END";
    private static final QueryEngine[] ENGINES = {QueryEngine.LEGACY, QueryEngine.BATCH};
    // the same values: no row takes the random branch, whose function makes legacy memoize a value read twice too
    private static final String M1 = "CASE WHEN n % 2 = 0 THEN ARRAY[]::DOUBLE[] WHEN n < 0 THEN rnd_double_array(1, 0, 0, 3) ELSE a END";
    private static final String M2 = "CASE WHEN n % 2 = 0 THEN ARRAY[]::DOUBLE[][] WHEN n < 0 THEN rnd_double_array(2, 0, 0, 3, 3) ELSE m END";
    private static final String M3 = "CASE WHEN n % 2 = 0 THEN ARRAY[]::DOUBLE[][][] WHEN n < 0 THEN rnd_double_array(3, 0, 0, 3, 3, 3) ELSE c END";
    // the reference stores in its even rows the empty arrays the expressions above compute
    private static final String R1 = "a";
    private static final String R2 = "m";
    private static final String R3 = "c";

    @Test
    public void testAggregateAndGroupByKey() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // array_count() of a NULL array is 0, so the NULL row 3 falls into the empty group
            assertBothEnginesAndReference(
                    "SELECT array_count(flatten(%2$s)) k, count() c, max(array_count(%2$s[1:2])) mx, first(transpose(%2$s)) f FROM %4$s GROUP BY k ORDER BY k",
                    """
                            k\tc\tmx\tf
                            0\t5\t0\t[]
                            3\t1\t3\t[[5.0],[6.0],[7.0]]
                            4\t1\t2\t[[1.0,3.0],[2.0,4.0]]
                            """
            );
            assertBothEnginesAndReference(
                    "SELECT dim_length(%2$s, 2) k, count() c FROM %4$s GROUP BY k ORDER BY k",
                    """
                            k\tc
                            null\t1
                            0\t4
                            2\t1
                            3\t1
                            """
            );
        });
    }

    @Test
    public void testBindVariableEmptyArrayReadTwice() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (DirectArray empty = new DirectArray(configuration)) {
                empty.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                empty.applyShape();
                bindVariableService.clear();
                bindVariableService.setArray(0, empty);
                assertBothEngines(
                        "SELECT n, CASE WHEN n % 2 = 0 THEN $1 ELSE a END v, v[1] f, v[2:3] s FROM t",
                        """
                                n\tv\tf\ts
                                1\t[1.0,2.0]\t1.0\t[2.0]
                                2\t[]\tnull\t[]
                                3\tnull\tnull\tnull
                                4\t[]\tnull\t[]
                                5\t[5.0,6.0,7.0]\t5.0\t[6.0]
                                6\t[]\tnull\t[]
                                7\t[]\tnull\t[]
                                """
                );
            }
        });
    }

    @Test
    public void testCaseOfEmptyAndRandomArray() throws Exception {
        assertMemoryLeak(() -> {
            // the reproducer, whose values are random: the outer query reads each value twice and keeps only its shape
            final String reproducer = "SELECT x, CASE WHEN x % 2 = 0 THEN ARRAY[]::DOUBLE[] ELSE rnd_double_array(1, 0, 0, 3) END arr FROM long_sequence(4)";
            assertBothEngines(
                    "SELECT x, array_count(arr) c, arr = ARRAY[]::DOUBLE[] e, arr[1] >= 0 f FROM (" + reproducer + ")",
                    """
                            x\tc\te\tf
                            1\t3\tfalse\ttrue
                            2\t0\ttrue\tfalse
                            3\t3\tfalse\ttrue
                            4\t0\ttrue\tfalse
                            """
            );
            for (QueryEngine queryEngine : ENGINES) {
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    // the projection of the reproducer itself, printed once: its values are random
                    printSql(reproducer);
                    final String printed = sink.toString();
                    final String[] lines = printed.split("\n");
                    Assert.assertEquals(printed, 5, lines.length);
                    Assert.assertEquals("x\tarr", lines[0]);
                    for (int i = 1; i < 5; i++) {
                        final String[] fields = lines[i].split("\t");
                        Assert.assertEquals(String.valueOf(i), fields[0]);
                        if (i % 2 == 0) {
                            Assert.assertEquals("[]", fields[1]);
                        } else {
                            Assert.assertEquals(fields[1], 3, fields[1].split(",").length);
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
        });
    }

    @Test
    public void testConstantDerivedViews() throws Exception {
        assertMemoryLeak(() -> {
            // a subscript out of the range of an empty array is NULL, as it is for any array
            assertBothEngines(
                    """
                            SELECT transpose(ARRAY[]::DOUBLE[][]) a, flatten(ARRAY[]::DOUBLE[][]) b, (ARRAY[]::DOUBLE[])[1:2] c,
                            (ARRAY[]::DOUBLE[][])[1] d, ARRAY[]::DOUBLE[] + ARRAY[1.0] e, matmul(ARRAY[]::DOUBLE[][], ARRAY[]::DOUBLE[][]) f,
                            flatten(CAST(ARRAY[] AS DOUBLE[][][])) g, transpose(ARRAY[]::DOUBLE[][][]) h, (ARRAY[]::DOUBLE[][][])[1:1, 1:2] i,
                            ARRAY[]::DOUBLE[][] - ARRAY[[1.0]] j
                            """,
                    """
                            a\tb\tc\td\te\tf\tg\th\ti\tj
                            []\t[]\t[]\tnull\t[]\t[]\t[]\t[]\t[]\t[]
                            """
            );
            assertBothEngines(
                    "SELECT * FROM UNNEST(ARRAY[]::DOUBLE[][])",
                    "value\n"
            );
            assertBothEngines(
                    "SELECT * FROM UNNEST(transpose(ARRAY[]::DOUBLE[][]))",
                    "value\n"
            );
        });
    }

    @Test
    public void testCreateTableAndInsertAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "SELECT n, " + M1 + " v, v[1] f, transpose(" + E2 + ") tr, flatten(" + M3 + ") fl FROM t";
            final String expected = """
                    n\tv\tf\ttr\tfl
                    1\t[1.0,2.0]\t1.0\t[[1.0,3.0],[2.0,4.0]]\t[1.0,2.0,3.0,4.0]
                    2\t[]\tnull\t[]\t[]
                    3\tnull\tnull\tnull\tnull
                    4\t[]\tnull\t[]\t[]
                    5\t[5.0,6.0,7.0]\t5.0\t[[5.0],[6.0],[7.0]]\t[5.0,6.0,7.0]
                    6\t[]\tnull\t[]\t[]
                    7\t[]\tnull\t[]\t[]
                    """;
            for (QueryEngine queryEngine : ENGINES) {
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    execute("CREATE TABLE r AS (" + select + ")");
                    execute("INSERT INTO r " + select + " WHERE n > 5");
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
                assertBothEngines("r", expected + """
                        6\t[]\tnull\t[]\t[]
                        7\t[]\tnull\t[]\t[]
                        """);
                execute("DROP TABLE r");
            }
        });
    }

    @Test
    public void testCreateTableAsSelectOfNullEmptyAndRandomArrays() throws Exception {
        assertMemoryLeak(() -> {
            for (QueryEngine queryEngine : ENGINES) {
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    execute("""
                            CREATE TABLE r AS (
                                SELECT x::INT n,
                                    CASE WHEN x % 200 = 1 THEN NULL WHEN x % 100 = 1 THEN ARRAY[]::DOUBLE[] ELSE rnd_double_array(1, 0, 0, 60) END arr,
                                    timestamp_sequence('2024-01-01', 7_000_000) ts
                                FROM long_sequence(30_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """);
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
                // x % 200 = 1 matches 150 of the 30_000 rows, x % 100 = 1 another 150; the length of a NULL array is NULL
                assertBothEngines(
                        "SELECT dim_length(arr, 1) d, array_count(arr) c, count() cnt FROM r GROUP BY d, c ORDER BY d, c",
                        """
                                d\tc\tcnt
                                null\t0\t150
                                0\t0\t150
                                60\t60\t29700
                                """
                );
                execute("DROP TABLE r");
            }
        });
    }

    @Test
    public void testDerivedViewsOfChangingShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertBothEnginesAndReference(
                    "SELECT n, transpose(%2$s) t, flatten(%2$s) f FROM %4$s",
                    """
                            n\tt\tf
                            1\t[[1.0,3.0],[2.0,4.0]]\t[1.0,2.0,3.0,4.0]
                            2\t[]\t[]
                            3\tnull\tnull
                            4\t[]\t[]
                            5\t[[5.0],[6.0],[7.0]]\t[5.0,6.0,7.0]
                            6\t[]\t[]
                            7\t[]\t[]
                            """
            );
            // a subscript out of the range of an empty array is NULL
            assertBothEnginesAndReference(
                    "SELECT n, %1$s[2:3] s1, %2$s[1] s2, %2$s[1:2] s3, %3$s[1] s4, %3$s[1:2, 1:1] s5 FROM %4$s",
                    """
                            n\ts1\ts2\ts3\ts4\ts5
                            1\t[2.0]\t[1.0,2.0]\t[[1.0,2.0]]\t[[1.0,2.0]]\t[]
                            2\t[]\tnull\t[]\tnull\t[]
                            3\tnull\tnull\tnull\tnull\tnull
                            4\t[]\tnull\t[]\tnull\t[]
                            5\t[6.0]\t[5.0,6.0,7.0]\t[[5.0,6.0,7.0]]\t[[5.0],[6.0],[7.0]]\t[]
                            6\t[]\tnull\t[]\tnull\t[]
                            7\t[]\tnull\t[]\tnull\t[]
                            """
            );
            assertBothEnginesAndReference(
                    "SELECT n, %1$s + ARRAY[1.0] b1, %2$s * ARRAY[[2.0]] b2, matmul(%2$s, transpose(%2$s)) p, transpose(%3$s) t3, flatten(%3$s) f3 FROM %4$s",
                    """
                            n\tb1\tb2\tp\tt3\tf3
                            1\t[2.0,3.0]\t[[2.0,4.0],[6.0,8.0]]\t[[5.0,11.0],[11.0,25.0]]\t[[[1.0,3.0]],[[2.0,4.0]]]\t[1.0,2.0,3.0,4.0]
                            2\t[]\t[]\t[]\t[]\t[]
                            3\tnull\tnull\tnull\tnull\tnull
                            4\t[]\t[]\t[]\t[]\t[]
                            5\t[6.0,7.0,8.0]\t[[10.0,12.0,14.0]]\t[[110.0]]\t[[[5.0],[6.0],[7.0]]]\t[5.0,6.0,7.0]
                            6\t[]\t[]\t[]\t[]\t[]
                            7\t[]\t[]\t[]\t[]\t[]
                            """
            );
        });
    }

    @Test
    public void testExplainShowsTypedEmptyArray() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT n, " + M1 + " v, v[1] f FROM t";
            final String expected = """
                    n\tv\tf
                    1\t[1.0,2.0]\t1.0
                    2\t[]\tnull
                    3\tnull\tnull
                    4\t[]\tnull
                    5\t[5.0,6.0,7.0]\t5.0
                    6\t[]\tnull
                    7\t[]\tnull
                    """;
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                // legacy memoizes the value v[1] reads, and prints the typed empty array as a constant
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                assertQuery(sql)
                        .withBatchPlanContaining("case(n % 2 = 0, array(), n < 0, rnd_double_array(1, 0, 0, 3), a) AS v")
                        .withPlanContaining("memoize(case([n%2=0,ARRAY[],n<0,rnd_double_array(1,0,ignored,3),a]))")
                        .noRandomAccess().expectSize().returns(expected);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery(sql).withBatchPlanContaining("case(n % 2 = 0, array(), n < 0, rnd_double_array(1, 0, 0, 3), a) AS v")
                        .noRandomAccess().sizeMayVary().returns(expected);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    assertBothEnginesAndReference(
                            "SELECT n FROM %4$s WHERE flatten(%2$s) = ARRAY[]::DOUBLE[]",
                            """
                                    n
                                    2
                                    4
                                    6
                                    7
                                    """
                    );
                    assertBothEnginesAndReference(
                            "SELECT n, transpose(%2$s) t FROM %4$s WHERE array_count(%2$s[1:2]) > 1 AND n > 0",
                            """
                                    n\tt
                                    1\t[[1.0,3.0],[2.0,4.0]]
                                    5\t[[5.0],[6.0],[7.0]]
                                    """
                    );
                    // the subquery memoizes v, which the filter and the projection both read
                    assertBothEnginesAndReference(
                            "SELECT * FROM (SELECT n, %1$s v, v[1] f FROM %4$s) WHERE v = ARRAY[]::DOUBLE[]",
                            """
                                    n\tv\tf
                                    2\t[]\tnull
                                    4\t[]\tnull
                                    6\t[]\tnull
                                    7\t[]\tnull
                                    """
                    );
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testInsertUntypedEmptyArray() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (n INT, a DOUBLE[], m DOUBLE[][])");
            // the column types the untyped literals, and the functions over typed ones fold to constants
            execute("""
                    INSERT INTO u VALUES
                        (1, ARRAY[], ARRAY[]),
                        (2, ARRAY[1.0], ARRAY[[1.0, 2.0]]),
                        (3, flatten(ARRAY[]::DOUBLE[][]), transpose(ARRAY[]::DOUBLE[][])),
                        (4, (ARRAY[]::DOUBLE[])[1:2], (ARRAY[]::DOUBLE[][])[1:2] + ARRAY[[1.0]])
                    """);
            assertBothEngines(
                    "SELECT n, a, m, transpose(m) t, m[1:1] s FROM u",
                    """
                            n\ta\tm\tt\ts
                            1\t[]\t[]\t[]\t[]
                            2\t[1.0]\t[[1.0,2.0]]\t[[1.0],[2.0]]\t[]
                            3\t[]\t[]\t[]\t[]
                            4\t[]\t[]\t[]\t[]
                            """
            );
        });
    }

    @Test
    public void testOrderByAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertBothEnginesAndReference(
                    "SELECT n, transpose(%2$s) t FROM %4$s ORDER BY n DESC LIMIT 3",
                    """
                            n\tt
                            7\t[]
                            6\t[]
                            5\t[[5.0],[6.0],[7.0]]
                            """
            );
            assertBothEnginesAndReference(
                    "SELECT n, %1$s v, v[1] f FROM %4$s ORDER BY n LIMIT -2",
                    """
                            n\tv\tf
                            6\t[]\tnull
                            7\t[]\tnull
                            """
            );
            assertBothEnginesAndReference(
                    "SELECT n, flatten(%2$s) f FROM %4$s ORDER BY array_count(flatten(%2$s)) DESC, n",
                    """
                            n\tf
                            1\t[1.0,2.0,3.0,4.0]
                            5\t[5.0,6.0,7.0]
                            2\t[]
                            3\tnull
                            4\t[]
                            6\t[]
                            7\t[]
                            """
            );
        });
    }

    @Test
    public void testReadTwice() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // v[1] reads v, which both engines then memoize
            assertBothEnginesAndReference(
                    "SELECT n, %1$s v, v[1] f FROM %4$s",
                    """
                            n\tv\tf
                            1\t[1.0,2.0]\t1.0
                            2\t[]\tnull
                            3\tnull\tnull
                            4\t[]\tnull
                            5\t[5.0,6.0,7.0]\t5.0
                            6\t[]\tnull
                            7\t[]\tnull
                            """
            );
            assertBothEnginesAndReference(
                    "SELECT n, %2$s v, v[1] f FROM %4$s",
                    """
                            n\tv\tf
                            1\t[[1.0,2.0],[3.0,4.0]]\t[1.0,2.0]
                            2\t[]\tnull
                            3\tnull\tnull
                            4\t[]\tnull
                            5\t[[5.0,6.0,7.0]]\t[5.0,6.0,7.0]
                            6\t[]\tnull
                            7\t[]\tnull
                            """
            );
            assertBothEnginesAndReference(
                    "SELECT n, %3$s v, v[1] f FROM %4$s",
                    """
                            n\tv\tf
                            1\t[[[1.0,2.0]],[[3.0,4.0]]]\t[[1.0,2.0]]
                            2\t[]\tnull
                            3\tnull\tnull
                            4\t[]\tnull
                            5\t[[[5.0],[6.0],[7.0]]]\t[[5.0],[6.0],[7.0]]
                            6\t[]\tnull
                            7\t[]\tnull
                            """
            );
            // an outer query reads the projected value twice
            assertBothEnginesAndReference(
                    "SELECT n, v, v v2 FROM (SELECT n, %1$s v FROM %4$s)",
                    """
                            n\tv\tv2
                            1\t[1.0,2.0]\t[1.0,2.0]
                            2\t[]\t[]
                            3\tnull\tnull
                            4\t[]\t[]
                            5\t[5.0,6.0,7.0]\t[5.0,6.0,7.0]
                            6\t[]\t[]
                            7\t[]\t[]
                            """
            );
        });
    }

    @Test
    public void testSubqueryCteAndUnion() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertBothEnginesAndReference(
                    "WITH q AS (SELECT n, %2$s v FROM %4$s) SELECT n, transpose(v) t, v[1] f FROM q WHERE n > 3",
                    """
                            n\tt\tf
                            4\t[]\tnull
                            5\t[[5.0],[6.0],[7.0]]\t[5.0,6.0,7.0]
                            6\t[]\tnull
                            7\t[]\tnull
                            """
            );
            assertBothEnginesAndReference(
                    "SELECT n, transpose(%2$s) t FROM %4$s WHERE n < 3 UNION ALL SELECT 0, transpose(ARRAY[]::DOUBLE[][]) FROM long_sequence(1)",
                    """
                            n\tt
                            1\t[[1.0,3.0],[2.0,4.0]]
                            2\t[]
                            0\t[]
                            """
            );
        });
    }

    private void assertBothEngines(String sql, String expected) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        for (QueryEngine queryEngine : ENGINES) {
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                // the queries run on factories of both engines, whose random access, size and timestamp differ
                assertQuery(sql).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        }
    }

    /**
     * Asserts {@code template} over table {@code t} with the expressions that read the typed empty array literal, with
     * and without the random branch, and over the reference table with its columns in their place. The template takes
     * the 1-D, 2-D and 3-D expressions as its arguments 1 to 3, and the table as argument 4.
     */
    private void assertBothEnginesAndReference(String template, String expected) throws Exception {
        final String reference = String.format(template, R1, R2, R3, "ref");
        assertBothEngines(reference, expected);
        for (String actual : new String[]{String.format(template, E1, E2, E3, "t"), String.format(template, M1, M2, M3, "t")}) {
            assertBothEngines(actual, expected);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            for (QueryEngine queryEngine : ENGINES) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    assertSqlCursors(reference, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
        }
    }

    private void createTables() throws Exception {
        // the odd rows hold what the expressions read from the columns; the even ones are replaced by the empty literal
        execute("CREATE TABLE t (n INT, a DOUBLE[], m DOUBLE[][], c DOUBLE[][][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    (1, ARRAY[1.0, 2.0], ARRAY[[1.0, 2.0], [3.0, 4.0]], ARRAY[[[1.0, 2.0]], [[3.0, 4.0]]], '2024-01-01T00:00:00.000000Z'),
                    (2, ARRAY[9.0], ARRAY[[9.0]], ARRAY[[[9.0]]], '2024-01-01T01:00:00.000000Z'),
                    (3, NULL, NULL, NULL, '2024-01-01T02:00:00.000000Z'),
                    (4, NULL, NULL, NULL, '2024-01-02T00:00:00.000000Z'),
                    (5, ARRAY[5.0, 6.0, 7.0], ARRAY[[5.0, 6.0, 7.0]], ARRAY[[[5.0], [6.0], [7.0]]], '2024-01-02T01:00:00.000000Z'),
                    (6, ARRAY[8.0, 8.5], ARRAY[[8.0], [8.5]], ARRAY[[[8.0, 8.5]]], '2024-01-02T02:00:00.000000Z'),
                    (7, '{}'::DOUBLE[], '{}'::DOUBLE[][], '{}'::DOUBLE[][][], '2024-01-03T00:00:00.000000Z')
                """);
        // the reference stores the empty arrays the text form parses, and no typed empty array literal
        execute("CREATE TABLE ref (n INT, a DOUBLE[], m DOUBLE[][], c DOUBLE[][][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO ref VALUES
                    (1, ARRAY[1.0, 2.0], ARRAY[[1.0, 2.0], [3.0, 4.0]], ARRAY[[[1.0, 2.0]], [[3.0, 4.0]]], '2024-01-01T00:00:00.000000Z'),
                    (2, '{}'::DOUBLE[], '{}'::DOUBLE[][], '{}'::DOUBLE[][][], '2024-01-01T01:00:00.000000Z'),
                    (3, NULL, NULL, NULL, '2024-01-01T02:00:00.000000Z'),
                    (4, '{}'::DOUBLE[], '{}'::DOUBLE[][], '{}'::DOUBLE[][][], '2024-01-02T00:00:00.000000Z'),
                    (5, ARRAY[5.0, 6.0, 7.0], ARRAY[[5.0, 6.0, 7.0]], ARRAY[[[5.0], [6.0], [7.0]]], '2024-01-02T01:00:00.000000Z'),
                    (6, '{}'::DOUBLE[], '{}'::DOUBLE[][], '{}'::DOUBLE[][][], '2024-01-02T02:00:00.000000Z'),
                    (7, '{}'::DOUBLE[], '{}'::DOUBLE[][], '{}'::DOUBLE[][][], '2024-01-03T00:00:00.000000Z')
                """);
    }
}
