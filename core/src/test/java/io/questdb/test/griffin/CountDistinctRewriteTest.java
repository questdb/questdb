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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.jit.JitUtil;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

public class CountDistinctRewriteTest extends AbstractCairoTest {
    @Test
    public void testColumnsRetainNullAndEmptyInputSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_types (i INT,l LONG,d DOUBLE,s STRING,v VARCHAR,ip IPv4)");
            execute("INSERT INTO cd_types VALUES (1,1,1,'a','a','1.2.3.4'),(1,1,1,'a','a','1.2.3.4'),"
                    + "(2,2,2,'b','b','1.2.3.5'),(null,null,null,null,null,null)");
            final ObjList<String> columns = new ObjList<>("i", "l", "d", "s", "v", "ip");
            final ObjList<String> notNull = new ObjList<>("i!=null", "l!=null", "d is not null", "s is not null", "v is not null", "ip!='null'");
            for (int i = 0, n = columns.size(); i < n; i++) {
                final String column = columns.getQuick(i);
                assertCountDistinct(
                        "SELECT count_distinct(" + column + ") c FROM cd_types",
                        "c\n2\n",
                        countPlan(column, notNull.getQuick(i)),
                        countBatchPlan(column, "null != " + column)
                );
                assertCountDistinct(
                        "SELECT count(DISTINCT " + column + ") c FROM cd_types WHERE i<0",
                        "c\n0\n",
                        countPlan(column, "(i<0 and " + notNull.getQuick(i) + ")"),
                        countBatchPlan(column, "i < 0 AND null != " + column)
                );
                assertCountDistinct(
                        "SELECT count_distinct(" + column + ") c FROM cd_types WHERE i=null",
                        "c\n0\n",
                        countPlan(column, "(i=null and " + notNull.getQuick(i) + ")"),
                        countBatchPlan(column, "i IS NULL AND null != " + column)
                );
            }
        });
    }

    @Test
    public void testComputedKeysOuterExpressionsAndOrderAliases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_expr (x LONG,s STRING,substring STRING)");
            execute("INSERT INTO cd_expr VALUES (1,'ab','present'),(1,'ac','present'),(2,'bc',null),(null,null,null)");
            final String exprGtZeroBatchPlan = """
                    -------------------------------------------
                    | Id | Operation      | Table   | Workers |
                    -------------------------------------------
                    |  0 | Group By       |         |       1 |
                    |  1 | └─Group By     |         |       1 |
                    |* 2 |   └─Table Scan | cd_expr |       1 |
                    -------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x + 1 AS column]
                          values: []
                      2 - filter: x > 0 AND null != x + 1
                    """;
            assertCountDistinct("SELECT count_distinct(x+1) c FROM cd_expr WHERE x>0", "c\n2\n", """
                    Count
                        Async Group By workers: 1
                          keys: [column]
                          keyFunctions: [x+1]
                          filter: (0<x and x+1!=null)
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_expr
                    """, exprGtZeroBatchPlan);
            assertCountDistinct("SELECT count_distinct(x+1) c FROM cd_expr WHERE x>0 ORDER BY 1", "c\n2\n", """
                    Count
                        Async Group By workers: 1
                          keys: [column]
                          keyFunctions: [x+1]
                          filter: (0<x and x+1!=null)
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_expr
                    """, exprGtZeroBatchPlan);
            assertCountDistinct("SELECT count_distinct(x+1) c FROM cd_expr WHERE x>0 ORDER BY c DESC LIMIT 1", "c\n2\n", """
                    Limit value: 1 skip-rows: 0 take-rows: 1
                        Count
                            Async Group By workers: 1
                              keys: [column]
                              keyFunctions: [x+1]
                              filter: (0<x and x+1!=null)
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cd_expr
                    """, """
                    ---------------------------------------------
                    | Id | Operation        | Table   | Workers |
                    ---------------------------------------------
                    |  0 | Limit            |         |       1 |
                    |  1 | └─Group By       |         |       1 |
                    |  2 |   └─Group By     |         |       1 |
                    |* 3 |     └─Table Scan | cd_expr |       1 |
                    ---------------------------------------------

                      0 - limit: 1
                      1 - values: [count() AS c]
                      2 - keys: [x + 1 AS column]
                          values: []
                      3 - filter: x > 0 AND null != x + 1
                    """);
            assertCountDistinct("SELECT count_distinct(substring(s,1,1)) c FROM cd_expr", "c\n2\n", """
                    Count
                        Async Group By workers: 1
                          keys: [substring]
                          keyFunctions: [substring(s,1,1)]
                          filter: substring(s,1,1) is not null
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_expr
                    """, """
                    -------------------------------------------
                    | Id | Operation      | Table   | Workers |
                    -------------------------------------------
                    |  0 | Group By       |         |       1 |
                    |  1 | └─Group By     |         |       1 |
                    |* 2 |   └─Table Scan | cd_expr |       1 |
                    -------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [substring(s, 1, 1)]
                          values: []
                      2 - filter: null != substring(s, 1, 1)
                    """);
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_expr ORDER BY count_distinct(x)", "c\n2\n", """
                    Count
                        Async Group By workers: 1
                          keys: [x]
                          filter: x!=null
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_expr
                    """, """
                    -------------------------------------------
                    | Id | Operation      | Table   | Workers |
                    -------------------------------------------
                    |  0 | Group By       |         |       1 |
                    |  1 | └─Group By     |         |       1 |
                    |* 2 |   └─Table Scan | cd_expr |       1 |
                    -------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                    """);
            assertCountDistinct("SELECT count_distinct(x)+1 c FROM cd_expr", "c\n3\n", """
                    VirtualRecord
                      functions: [count_distinct+1]
                        Count
                            Async Group By workers: 1
                              keys: [x]
                              filter: x!=null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cd_expr
                    """, """
                    ---------------------------------------------
                    | Id | Operation        | Table   | Workers |
                    ---------------------------------------------
                    |  0 | Projection       |         |       1 |
                    |  1 | └─Group By       |         |       1 |
                    |  2 |   └─Group By     |         |       1 |
                    |* 3 |     └─Table Scan | cd_expr |       1 |
                    ---------------------------------------------

                      0 - columns: [count_distinct + 1 AS c]
                      1 - values: [count() AS count_distinct]
                      2 - keys: [x]
                          values: []
                      3 - filter: null != x
                    """);
            assertCountDistinct("SELECT count_distinct(x) c,42 k FROM cd_expr", "c\tk\n2\t42\n", """
                    VirtualRecord
                      functions: [c,42]
                        Count
                            Async Group By workers: 1
                              keys: [x]
                              filter: x!=null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cd_expr
                    """, """
                    ---------------------------------------------
                    | Id | Operation        | Table   | Workers |
                    ---------------------------------------------
                    |  0 | Projection       |         |       1 |
                    |  1 | └─Group By       |         |       1 |
                    |  2 |   └─Group By     |         |       1 |
                    |* 3 |     └─Table Scan | cd_expr |       1 |
                    ---------------------------------------------

                      0 - columns: [c, 42 AS k]
                      1 - values: [count() AS c]
                      2 - keys: [x]
                          values: []
                      3 - filter: null != x
                    """);
            assertCountDistinct("SELECT count_distinct(x) a,count_distinct(x) b FROM cd_expr ORDER BY 2", "a\tb\n2\t2\n", """
                    SelectedRecord
                        Count
                            Async Group By workers: 1
                              keys: [x]
                              filter: x!=null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cd_expr
                    """, """
                    ---------------------------------------------
                    | Id | Operation        | Table   | Workers |
                    ---------------------------------------------
                    |  0 | Projection       |         |       1 |
                    |  1 | └─Group By       |         |       1 |
                    |  2 |   └─Group By     |         |       1 |
                    |* 3 |     └─Table Scan | cd_expr |       1 |
                    ---------------------------------------------

                      0 - columns: [a, a AS b]
                      1 - values: [count() AS a]
                      2 - keys: [x]
                          values: []
                      3 - filter: null != x
                    """);
            assertCountDistinct("SELECT count_distinct(substring(s,1,1)) c FROM cd_expr WHERE substring!=null", "c\n1\n", """
                    Count
                        Async Group By workers: 1
                          keys: [substring]
                          keyFunctions: [substring(s,1,1)]
                          filter: (substring is not null and substring(s,1,1) is not null)
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_expr
                    """, """
                    -------------------------------------------
                    | Id | Operation      | Table   | Workers |
                    -------------------------------------------
                    |  0 | Group By       |         |       1 |
                    |  1 | └─Group By     |         |       1 |
                    |* 2 |   └─Table Scan | cd_expr |       1 |
                    -------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [substring(s, 1, 1)]
                          values: []
                      2 - filter: substring IS NOT NULL AND null != substring(s, 1, 1)
                    """);
            assertCountDistinct("SELECT count_distinct('M'::CHAR) a0 FROM cd_expr ORDER BY 1", "a0\n1\n", """
                    Count
                        Async Group By workers: 1
                          keys: [cast]
                          keyFunctions: ['M']
                          filter: null
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_expr
                    """, """
                    ---------------------------------------------
                    | Id | Operation        | Table   | Workers |
                    ---------------------------------------------
                    |  0 | Group By         |         |       1 |
                    |  1 | └─Group By       |         |       1 |
                    |* 2 |   └─Filter       |         |       1 |
                    |  3 |     └─Table Scan | cd_expr |       1 |
                    ---------------------------------------------

                      0 - values: [count() AS a0]
                      1 - keys: ['M' AS cast]
                          values: []
                      2 - filter: true
                    """);
            assertCountDistinct("SELECT count_distinct(null::LONG) a0 FROM cd_expr ORDER BY 1", "a0\n0\n", """
                    Count
                        GroupBy vectorized: false
                          keys: [cast]
                            Empty table
                    """, """
                    -------------------------------------------
                    | Id | Operation      | Table   | Workers |
                    -------------------------------------------
                    |  0 | Group By       |         |       1 |
                    |  1 | └─Group By     |         |       1 |
                    |  2 |   └─Empty Scan | cd_expr |       1 |
                    -------------------------------------------

                      0 - values: [count() AS a0]
                      1 - keys: [null AS cast]
                          values: []
                    """);
        });
    }

    @Test
    public void testNonRewrittenAggregateShapesAndSourceBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_a (x INT,s SYMBOL)");
            execute("CREATE TABLE cd_b (y INT)");
            execute("INSERT INTO cd_a VALUES (1,'b'),(1,'a'),(2,'b'),(null,null)");
            execute("INSERT INTO cd_b VALUES (1),(2)");
            assertCountDistinct("SELECT count_distinct(s) c FROM cd_a", "c\n2\n", """
                    GroupBy vectorized: false
                      values: [count_distinct(s)]
                        PageFrame
                            Row forward scan
                            Frame forward scan on: cd_a
                    """, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | cd_a  |       1 |
                    ---------------------------------------

                      0 - values: [count_distinct(s) AS c]
                    """);
            assertCountDistinct("SELECT count_distinct(10) c FROM cd_a", "c\n1\n", """
                    Async Group By workers: 1
                      vectorized: false
                      values: [count_distinct(10)]
                      filter: null
                        PageFrame
                            Row forward scan
                            Frame forward scan on: cd_a
                    """, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | cd_a  |       1 |
                    ---------------------------------------

                      0 - values: [count_distinct(10) AS c]
                    """);
            assertCountDistinct("SELECT count_distinct(x) a,count_distinct(s) b FROM cd_a", "a\tb\n2\t2\n", """
                    Async Group By workers: 1
                      vectorized: false
                      values: [count_distinct(x),count_distinct(s)]
                      filter: null
                        PageFrame
                            Row forward scan
                            Frame forward scan on: cd_a
                    """, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | cd_a  |       1 |
                    ---------------------------------------

                      0 - values: [count_distinct(x) AS a, count_distinct(s) AS b]
                    """);
            assertCountDistinct("SELECT s,count_distinct(x) c FROM cd_a GROUP BY s ORDER BY s", """
                    s	c
                    	0
                    a	1
                    b	2
                    """, """
                    Encode sort light
                      keys: [s]
                        Async Group By workers: 1
                          keys: [s]
                          values: [count_distinct(x)]
                          filter: null
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_a
                    """, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Sort           |       |       1 |
                    |  1 | └─Group By     |       |       1 |
                    |  2 |   └─Table Scan | cd_a  |       1 |
                    -----------------------------------------

                      0 - keys: [s]
                      1 - keys: [s]
                          values: [count_distinct(x) AS c]
                    """);
            assertCountDistinct("SELECT count_distinct(x) c FROM (SELECT x FROM cd_a LIMIT 2)", "c\n1\n", """
                    GroupBy vectorized: false
                      values: [count_distinct(x)]
                        Limit value: 2 skip-rows: 0 take-rows: 2
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_a
                    """, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Group By       |       |       1 |
                    |  1 | └─Limit        |       |       1 |
                    |  2 |   └─Table Scan | cd_a  |       1 |
                    -----------------------------------------

                      0 - values: [count_distinct(x) AS c]
                      1 - limit: 2
                    """);
            assertCountDistinct("SELECT count_distinct(x) c FROM (SELECT x FROM cd_a)", "c\n2\n", """
                    Async Group By workers: 1
                      vectorized: false
                      values: [count_distinct(x)]
                      filter: null
                        PageFrame
                            Row forward scan
                            Frame forward scan on: cd_a
                    """, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | cd_a  |       1 |
                    ---------------------------------------

                      0 - values: [count_distinct(x) AS c]
                    """);
            assertCountDistinct("SELECT count_distinct(a.x) c FROM cd_a a CROSS JOIN cd_b b", "c\n2\n", """
                    GroupBy vectorized: false
                      values: [count_distinct(a.x)]
                        Cross Join
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_a
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_b
                    """, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Group By       |       |       1 |
                    |  1 | └─Cross Join   |       |       1 |
                    |  2 |   ├─Table Scan | cd_a  |       1 |
                    |  3 |   └─Table Scan | cd_b  |       1 |
                    -----------------------------------------

                      0 - values: [count_distinct(a.x) AS c]

                    Note
                      - operation 1 builds the input that reports fewer rows when it executes and probes the other
                    """);
            assertCountDistinct("SELECT count_distinct(x) c FROM long_sequence(4)", "c\n4\n", """
                    Count
                        Stream Group By
                          keys: [x]
                            Filter filter: x!=null
                                long_sequence count: 4
                    """, """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Group By            |               |       1 |
                    |  1 | └─Stream Group By   |               |       1 |
                    |* 2 |   └─Filter          |               |       1 |
                    |  3 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                      3 - count: 4
                    """);
        });
    }

    @Test
    public void testArrayArgumentBindsUnrewritten() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_array (arr DOUBLE[], grid DOUBLE[][])");
            execute("INSERT INTO cd_array VALUES (ARRAY[1.0, 2.0], ARRAY[[1.0]]), (ARRAY[1.0, 3.0], NULL), (NULL, NULL)");
            assertQuery("SELECT count_distinct(arr) c FROM cd_array")
                    .noLeakCheck()
                    .fails(7, "there is no matching function `count_distinct` with the argument types: (DOUBLE[])");
            assertQuery("SELECT count_distinct(grid) c FROM cd_array")
                    .noLeakCheck()
                    .fails(7, "there is no matching function `count_distinct` with the argument types: (DOUBLE[][])");
            assertQuery("SELECT count_distinct(arr[1:2]) c FROM cd_array")
                    .noLeakCheck()
                    .fails(7, "there is no matching function `count_distinct` with the argument types: (DOUBLE[])");
            assertCountDistinct("SELECT count_distinct(arr[2]) c FROM cd_array", "c\n2\n", """
                    Count
                        Async Group By workers: 1
                          keys: [[]]
                          keyFunctions: [arr[2]]
                          filter: arr[2] is not null
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_array
                    """, """
                    --------------------------------------------
                    | Id | Operation      | Table    | Workers |
                    --------------------------------------------
                    |  0 | Group By       |          |       1 |
                    |  1 | └─Group By     |          |       1 |
                    |* 2 |   └─Table Scan | cd_array |       1 |
                    --------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [[](arr, 2)]
                          values: []
                      2 - filter: null != [](arr, 2)
                    """);
        });
    }

    @Test
    public void testScalarSubQueryArgumentIsRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_scalar (i INT)");
            execute("INSERT INTO cd_scalar VALUES (1), (2), (2)");
            assertQuery("SELECT count_distinct((SELECT max(i) FROM cd_scalar)) c FROM cd_scalar")
                    .noLeakCheck()
                    .fails(7, "there is no matching function `count_distinct` with the argument types: (CURSOR)");
            assertQuery("SELECT count_distinct((SELECT max(i) FROM cd_scalar)) c FROM cd_scalar WHERE i > 0")
                    .noLeakCheck()
                    .fails(7, "there is no matching function `count_distinct` with the argument types: (CURSOR)");
            assertQuery("SELECT count_distinct(i) c FROM cd_scalar")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c
                            2
                            """);
        });
    }

    @Test
    public void testUntypedParameterTakesTheTypeOfAGroupingKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_param (x INT)");
            execute("INSERT INTO cd_param VALUES (1),(2)");
            bindVariableService.clear();
            try (RecordCursorFactory ignored = select("SELECT count_distinct($1) c, count_distinct(x) d FROM cd_param")) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
            }
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT count_distinct($1) c FROM cd_param")) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                assertRowsOnly(factory, "c\n0\n");
                bindVariableService.setStr(0, "a");
                assertRowsOnly(factory, "c\n1\n");
            }
            assertCountDistinct("SELECT count_distinct($1) c FROM cd_param", "c\n1\n", """
                    Count
                        Async Group By workers: 1
                          keys: [$1]
                          keyFunctions: [$0::string]
                          filter: null
                            Filter filter: $0::string is not null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cd_param
                    """, """
                    ----------------------------------------------
                    | Id | Operation        | Table    | Workers |
                    ----------------------------------------------
                    |  0 | Group By         |          |       1 |
                    |  1 | └─Group By       |          |       1 |
                    |* 2 |   └─Filter       |          |       1 |
                    |  3 |     └─Table Scan | cd_param |       1 |
                    ----------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [$1 AS $1]
                          values: []
                      2 - filter: null != $1
                    """);
        });
    }

    @Test
    public void testLatestOnSelectsRowsBeforeNullArgumentFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_latest_null (ts TIMESTAMP,k INT,x VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO cd_latest_null VALUES (0,1,'p'),(1,2,'q'),(2,1,null),(3,3,'q'),(4,2,null)");
            assertCountDistinct("SELECT count(DISTINCT x) c FROM cd_latest_null LATEST ON ts PARTITION BY k", "c\n1\n", """
                    Count
                        GroupBy vectorized: false
                          keys: [x]
                            Filter filter: x is not null
                                LatestByAllFiltered
                                    Row backward scan
                                    Frame backward scan on: cd_latest_null
                    """, """
                    ------------------------------------------------------
                    | Id | Operation          | Table          | Workers |
                    ------------------------------------------------------
                    |  0 | Group By           |                |       1 |
                    |  1 | └─Group By         |                |       1 |
                    |* 2 |   └─Filter         |                |       1 |
                    |  3 |     └─Latest By    |                |       1 |
                    |  4 |       └─Table Scan | cd_latest_null |       1 |
                    ------------------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                      3 - keys: [k]
                          timestamp: ts
                      4 - order: ts desc
                    """);
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_latest_null WHERE k!=3 LATEST ON ts PARTITION BY k", "c\n0\n", """
                    Count
                        GroupBy vectorized: false
                          keys: [x]
                            Filter filter: x is not null
                                LatestByAllFiltered
                                    Row backward scan
                                      filter: k!=3
                                    Frame backward scan on: cd_latest_null
                    """, """
                    ------------------------------------------------------
                    | Id | Operation          | Table          | Workers |
                    ------------------------------------------------------
                    |  0 | Group By           |                |       1 |
                    |  1 | └─Group By         |                |       1 |
                    |* 2 |   └─Filter         |                |       1 |
                    |  3 |     └─Latest By    |                |       1 |
                    |* 4 |       └─Table Scan | cd_latest_null |       1 |
                    ------------------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                      3 - keys: [k]
                          timestamp: ts
                      4 - filter: k != 3
                          order: ts desc
                    """);
        });
    }

    @Test
    public void testLatestWhereAndUnionKeepTheirOccurrenceBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_latest (ts TIMESTAMP,k SYMBOL,x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO cd_latest VALUES (0,'a',1),(1,'b',2),(2,'a',null),(3,'b',2)");
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_latest LATEST ON ts PARTITION BY k", """
                    c
                    1
                    """, """
                    Count
                        GroupBy vectorized: false
                          keys: [x]
                            Filter filter: x!=null
                                LatestByDeferredListValuesFiltered
                                    Frame backward scan on: cd_latest
                    """, """
                    -------------------------------------------------
                    | Id | Operation          | Table     | Workers |
                    -------------------------------------------------
                    |  0 | Group By           |           |       1 |
                    |  1 | └─Group By         |           |       1 |
                    |* 2 |   └─Filter         |           |       1 |
                    |  3 |     └─Latest By    |           |       1 |
                    |  4 |       └─Table Scan | cd_latest |       1 |
                    -------------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                      3 - keys: [k]
                          timestamp: ts
                      4 - order: ts desc
                    """);
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_latest WHERE k='a' LATEST ON ts PARTITION BY k", """
                    c
                    0
                    """, """
                    Count
                        GroupBy vectorized: false
                          keys: [x]
                            Filter filter: x!=null
                                LatestByValueDeferredFiltered
                                  symbolFilter: k='a'
                                    Frame backward scan on: cd_latest
                    """, """
                    -------------------------------------------------
                    | Id | Operation          | Table     | Workers |
                    -------------------------------------------------
                    |  0 | Group By           |           |       1 |
                    |  1 | └─Group By         |           |       1 |
                    |* 2 |   └─Filter         |           |       1 |
                    |* 3 |     └─Latest By    |           |       1 |
                    |  4 |       └─Table Scan | cd_latest |       1 |
                    -------------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                      3 - keys: [k]
                          timestamp: ts
                          filter: k IN ('a')
                      4 - order: ts desc
                    """);
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_latest UNION ALL SELECT count_distinct(x) c FROM cd_latest WHERE x=1",
                    "c\n2\n1\n", """
                            Union All
                                Count
                                    Async Group By workers: 1
                                      keys: [x]
                                      filter: x!=null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cd_latest
                                Count
                                    Async Group By workers: 1
                                      keys: [x]
                                      filter: (x=1 and x!=null)
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cd_latest
                            """, """
                            -----------------------------------------------
                            | Id | Operation        | Table     | Workers |
                            -----------------------------------------------
                            |  0 | Union All        |           |       1 |
                            |  1 | ├─Group By       |           |       1 |
                            |  2 | │ └─Group By     |           |       1 |
                            |* 3 | │   └─Table Scan | cd_latest |       1 |
                            |  4 | └─Group By       |           |       1 |
                            |  5 |   └─Group By     |           |       1 |
                            |* 6 |     └─Table Scan | cd_latest |       1 |
                            -----------------------------------------------

                              1 - values: [count() AS c]
                              2 - keys: [x]
                                  values: []
                              3 - filter: null != x
                              4 - values: [count() AS c]
                              5 - keys: [x]
                                  values: []
                              6 - filter: x = 1 AND null != x
                            """);
            assertCountDistinct("WITH q AS (SELECT * FROM cd_latest) SELECT count_distinct(x) c FROM q UNION ALL SELECT count_distinct(x) c FROM q WHERE x=1",
                    "c\n2\n1\n", """
                            Union All
                                Async Group By workers: 1
                                  vectorized: false
                                  values: [count_distinct(x)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cd_latest
                                Async Group By workers: 1
                                  vectorized: false
                                  values: [count_distinct(x)]
                                  filter: x=1
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cd_latest
                            """, """
                            ---------------------------------------------
                            | Id | Operation      | Table     | Workers |
                            ---------------------------------------------
                            |  0 | Union All      |           |       1 |
                            |  1 | ├─Group By     |           |       1 |
                            |  2 | │ └─Table Scan | cd_latest |       1 |
                            |  3 | └─Group By     |           |       1 |
                            |* 4 |   └─Table Scan | cd_latest |       1 |
                            ---------------------------------------------

                              1 - values: [count_distinct(x) AS c]
                              3 - values: [count_distinct(x) AS c]
                              4 - filter: x = 1
                            """);
            assertCountDistinct("WITH q AS (SELECT * FROM cd_latest) SELECT count_distinct(x) c FROM q "
                            + "WHERE lower(CASE WHEN x IN (1,2) THEN x::STRING ELSE '' END)='1'",
                    "c\n1\n", """
                            Async Group By workers: 1
                              vectorized: false
                              values: [count_distinct(x)]
                              filter: to_lowercase(case([x in [1,2],x::string,'']))='1'
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cd_latest
                            """, """
                            -------------------------------------------
                            | Id | Operation    | Table     | Workers |
                            -------------------------------------------
                            |  0 | Group By     |           |       1 |
                            |* 1 | └─Table Scan | cd_latest |       1 |
                            -------------------------------------------

                              0 - values: [count_distinct(x) AS c]
                              1 - filter: lower(case(x IN (1, 2), x::STRING, '')) = '1'
                            """);
        });
    }

    @Test
    public void testRewrittenFilterCompilesAsUserFilter() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_jit (ts TIMESTAMP,k SYMBOL,x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO cd_jit VALUES (0,'a',1),(1,'b',2),(2,'a',null),(3,'b',2)");
            final String groupByPlan = """
                    Count
                        Async JIT Group By workers: 1
                          keys: [x]
                          filter: x!=null
                            PageFrame
                                Row forward scan
                                Frame forward scan on: cd_jit
                    """;
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_jit", "c\n2\n", groupByPlan, """
                    ------------------------------------------
                    | Id | Operation      | Table  | Workers |
                    ------------------------------------------
                    |  0 | Group By       |        |       1 |
                    |  1 | └─Group By     |        |       1 |
                    |* 2 |   └─Table Scan | cd_jit |       1 |
                    ------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                    """, SqlJitMode.JIT_MODE_ENABLED);
            assertCountDistinct("SELECT count() c FROM (SELECT x FROM cd_jit WHERE x != null GROUP BY x)", "c\n2\n", groupByPlan, """
                    ------------------------------------------
                    | Id | Operation      | Table  | Workers |
                    ------------------------------------------
                    |  0 | Group By       |        |       1 |
                    |  1 | └─Group By     |        |       1 |
                    |* 2 |   └─Table Scan | cd_jit |       1 |
                    ------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: x IS NOT NULL
                    """, SqlJitMode.JIT_MODE_ENABLED);
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_jit LATEST ON ts PARTITION BY k", "c\n1\n", """
                    Count
                        GroupBy vectorized: false
                          keys: [x]
                            Filter filter: x!=null
                                LatestByDeferredListValuesFiltered
                                    Frame backward scan on: cd_jit
                    """, """
                    ----------------------------------------------
                    | Id | Operation          | Table  | Workers |
                    ----------------------------------------------
                    |  0 | Group By           |        |       1 |
                    |  1 | └─Group By         |        |       1 |
                    |* 2 |   └─Filter         |        |       1 |
                    |  3 |     └─Latest By    |        |       1 |
                    |  4 |       └─Table Scan | cd_jit |       1 |
                    ----------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                      3 - keys: [k]
                          timestamp: ts
                      4 - order: ts desc
                    """, SqlJitMode.JIT_MODE_ENABLED);
            assertCountDistinct("SELECT count_distinct(x) c FROM cd_jit WHERE k='a' LATEST ON ts PARTITION BY k", "c\n0\n", """
                    Count
                        GroupBy vectorized: false
                          keys: [x]
                            Filter filter: x!=null
                                LatestByValueDeferredFiltered
                                  symbolFilter: k='a'
                                    Frame backward scan on: cd_jit
                    """, """
                    ----------------------------------------------
                    | Id | Operation          | Table  | Workers |
                    ----------------------------------------------
                    |  0 | Group By           |        |       1 |
                    |  1 | └─Group By         |        |       1 |
                    |* 2 |   └─Filter         |        |       1 |
                    |* 3 |     └─Latest By    |        |       1 |
                    |  4 |       └─Table Scan | cd_jit |       1 |
                    ----------------------------------------------

                      0 - values: [count() AS c]
                      1 - keys: [x]
                          values: []
                      2 - filter: null != x
                      3 - keys: [k]
                          timestamp: ts
                          filter: k IN ('a')
                      4 - order: ts desc
                    """, SqlJitMode.JIT_MODE_ENABLED);
        });
    }

    @Test
    public void testInvalidColumnAndOrderingDiagnosticsRecover() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_errors (x INT)");
            execute("INSERT INTO cd_errors VALUES (1)");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertErrorRecovers(compiler, "SELECT count_distinct(missing) FROM cd_errors", 22, "Invalid column: missing");
                assertErrorRecovers(compiler, "SELECT count_distinct(x) c FROM cd_errors ORDER BY 2", 51, "order column position is out of range [max=1]");
                assertErrorRecovers(compiler, "SELECT count_distinct(x) c FROM cd_errors ORDER BY missing", 51, "Invalid column: missing");
                assertErrorRecovers(compiler, "SELECT count_distinct(sum(x)) FROM cd_errors", 22, "Aggregate function cannot be passed as an argument");
                assertErrorRecovers(compiler, "SELECT count_distinct(count()) FROM cd_errors", 22, "Aggregate function cannot be passed as an argument");
                assertErrorRecovers(compiler, "SELECT count_distinct(sum(x) + 1) FROM cd_errors", 22, "Aggregate function cannot be passed as an argument");
                assertErrorRecovers(compiler, "SELECT count_distinct(sum(missing)) FROM cd_errors", 26, "Invalid column: missing");
            }
        });
    }

    @Test
    public void testNonDeterministicKeyIsNotRewritten() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_rnd AS (SELECT x::INT x FROM long_sequence(50))");
            assertQuery("SELECT count_distinct(rnd_int(0, 1, 1)) c FROM long_sequence(50)")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("values: [count_distinct(rnd_int(0,1,1))]")
                    .withPlanNotContaining("Count\n")
                    .withBatchPlanContaining("values: [count_distinct(rnd_int(0, 1, 1)) AS c]")
                    .withBatchPlanNotContaining("count()")
                    .returns("""
                            c
                            2
                            """);
            assertQuery("SELECT count_distinct(rnd_int(0, 1, 1)) c FROM cd_rnd")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("values: [count_distinct(rnd_int(0,1,1))]")
                    .withPlanNotContaining("Count\n")
                    .withBatchPlanContaining("values: [count_distinct(rnd_int(0, 1, 1)) AS c]")
                    .withBatchPlanNotContaining("count()")
                    .returns("""
                            c
                            2
                            """);
            assertQuery("SELECT count_distinct(CASE WHEN rnd_boolean() THEN 1 ELSE null END) c FROM cd_rnd")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("values: [count_distinct(")
                    .withPlanNotContaining("Count\n")
                    .withBatchPlanContaining("values: [count_distinct(")
                    .withBatchPlanNotContaining("count()")
                    .returns("""
                            c
                            1
                            """);
        });
    }

    @Test
    public void testRetainedComputedKeySurvivesCompilerReuseAndReopens() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cd_lifetime (x INT)");
            execute("INSERT INTO cd_lifetime VALUES (1),(1),(2),(3),(null)");
            final String sql = "SELECT count_distinct(CASE WHEN x IN (1,2) THEN x ELSE null END) c FROM cd_lifetime";
            RecordCursorFactory retained = null;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                    try (RecordCursorFactory ignored = compiler.compile("SELECT count_distinct(x+10) other FROM cd_lifetime", sqlExecutionContext).getRecordCursorFactory()) {
                        compiler.clear();
                    }
                }
                assertRowsOnly(retained, "c\n2\n");
                execute("INSERT INTO cd_lifetime VALUES (2),(1),(null)");
                assertRowsOnly(retained, "c\n2\n");
            } finally {
                Misc.free(retained);
            }
        });
    }

    private static String countBatchPlan(String key, String filter) {
        return "--------------------------------------------\n"
                + "| Id | Operation      | Table    | Workers |\n"
                + "--------------------------------------------\n"
                + "|  0 | Group By       |          |       1 |\n"
                + "|  1 | └─Group By     |          |       1 |\n"
                + "|* 2 |   └─Table Scan | cd_types |       1 |\n"
                + "--------------------------------------------\n"
                + "\n"
                + "  0 - values: [count() AS c]\n"
                + "  1 - keys: [" + key + "]\n"
                + "      values: []\n"
                + "  2 - filter: " + filter + "\n";
    }

    private static String countPlan(String key, String filter) {
        return "Count\n"
                + "    Async Group By workers: 1\n"
                + "      keys: [" + key + "]\n"
                + "      filter: " + filter + "\n"
                + "        PageFrame\n"
                + "            Row forward scan\n"
                + "            Frame forward scan on: cd_types\n";
    }

    private void assertCountDistinct(String sql, String expectedRows, String expectedPlan, String expectedBatchPlan) throws Exception {
        assertCountDistinct(sql, expectedRows, expectedPlan, expectedBatchPlan, SqlJitMode.JIT_MODE_DISABLED);
    }

    private void assertCountDistinct(String sql, String expectedRows, String expectedPlan, String expectedBatchPlan, int jitMode) throws Exception {
        sqlExecutionContext.setJitMode(jitMode);
        assertQuery(sql)
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .withPlan(expectedPlan)
                .withBatchPlan(expectedBatchPlan)
                .returns(expectedRows);
    }

    private void assertErrorRecovers(SqlCompilerImpl compiler, String sql, int position, String message) throws Exception {
        try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.fail(sql);
        } catch (SqlException e) {
            Assert.assertEquals(sql, position, e.getPosition());
            TestUtils.assertEquals(message, e.getFlyweightMessage());
        }
        try (RecordCursorFactory factory = compiler.compile("SELECT count_distinct(x) c FROM cd_errors", sqlExecutionContext).getRecordCursorFactory()) {
            assertRowsOnly(factory, "c\n1\n");
        }
    }
}
