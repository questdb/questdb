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

import io.questdb.PropertyKey;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.codegen.SqlCodeGenerator;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.engine.groupby.SampleByTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

public class SqlOptimiserTest extends AbstractSqlParserTest {
    private static final String orderByAdviceDdl = """
            CREATE TABLE t (
              s SYMBOL index,
              ts TIMESTAMP
            ) timestamp(ts) PARTITION BY DAY;""";
    private static final String orderByAdviceDml =
            "INSERT INTO t (s, ts) VALUES" +
                    " ('a', '2023-09-01T00:00:00.000Z')," +
                    " ('a', '2023-09-01T00:10:00.000Z')," +
                    " ('a', '2023-09-01T00:20:00.000Z')," +
                    " ('b', '2023-09-01T00:05:00.000Z')," +
                    " ('b', '2023-09-01T00:15:00.000Z')," +
                    " ('b', '2023-09-01T00:25:00.000Z')," +
                    " ('c', '2023-09-01T01:00:00.000Z')," +
                    " ('c', '2023-09-01T02:00:00.000Z')," +
                    " ('c', '2023-09-01T03:00:00.000Z')";
    private static final List<String> outerJoinTypes = Arrays.asList("left", "right", "full");
    private static final String tradesDdl = """
            CREATE TABLE 'trades' (
              symbol SYMBOL,
              side SYMBOL,
              price DOUBLE,
              amount DOUBLE,
              timestamp TIMESTAMP
            ) timestamp (timestamp) PARTITION BY DAY WAL;""";
    private static final String tripsDdl = """
            
            CREATE TABLE 'trips' (
              cab_type SYMBOL capacity 12,
              vendor_id SYMBOL capacity 8,
              pickup_datetime TIMESTAMP
            ) timestamp (pickup_datetime) PARTITION BY MONTH WAL;""";

    @Before
    public void setUp() {
        super.setUp();
        SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = true;
    }

    @Test
    public void testAliasAppearsInFuncArgs1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int );");
            final String query = "select x1, sum(x1) from (select x x1 from y)";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x1, sum]
                              Aggregate
                                keys: [x1]
                                values: [sum(x1) AS sum]
                                Project
                                  columns: [x AS x1]
                                  Scan
                                    table: y
                                    columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x AS x1]
                                  values: [sum(x)]
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: true workers: 1
                              keys: [x]
                              values: [sum(x)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasAppearsInFuncArgs2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int );");
            final String query = "select concat(lpad(x1::string, 5)), x1, sum(x1) from (select x x1 from y)";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [concat, x1, sum]
                              Aggregate
                                keys: [concat(lpad(cast(x1, STRING), 5)) AS concat, x1]
                                values: [sum(x1) AS sum]
                                Project
                                  columns: [x AS x1]
                                  Scan
                                    table: y
                                    columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [concat(lpad(x::STRING, 5)), x AS x1]
                                  values: [sum(x)]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [concat,x1]
                              keyFunctions: [concat([lpad(x::string,5)])]
                              values: [sum(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasAppearsInFuncArgs3() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int );");
            final String query = "select concat(lpad(x1::string, 5)), x1 from (select x x1 from y) group by x1";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [concat(lpad(cast(x1, STRING), 5)) AS concat, x1]
                              Aggregate
                                keys: [x1]
                                values: []
                                Project
                                  columns: [x AS x1]
                                  Scan
                                    table: y
                                    columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [concat(lpad(x1::STRING, 5)), x1]
                              1 - keys: [x AS x1]
                                  values: []
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [concat([lpad(x1::string,5)]),x1]
                                GroupBy vectorized: true workers: 1
                                  keys: [x]
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasAppearsInFuncArgs4() throws Exception {
        // check aliases are case-insensitive
        assertMemoryLeak(() -> {
            execute("create table y ( x int );");
            final String query = "select x1, sum(x1), max(X1) from (select x X1 from y)";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x1, sum, max]
                              Aggregate
                                keys: [X1 AS x1]
                                values: [sum(X1) AS sum, max(X1) AS max]
                                Project
                                  columns: [x AS X1]
                                  Scan
                                    table: y
                                    columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x AS x1]
                                  values: [sum(x), max(x)]
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: true workers: 1
                              keys: [x]
                              values: [sum(x),max(x)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasAppearsInFuncArgs5() throws Exception {
        // test function on its own is caught
        assertMemoryLeak(() -> {
            execute("create table y ( x int );");
            final String query = "select sum(x1) from (select x x1 from y)";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [sum]
                              Aggregate
                                keys: []
                                values: [sum(x1) AS sum]
                                Project
                                  columns: [x AS x1]
                                  Scan
                                    table: y
                                    columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - values: [sum(x)]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [sum(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasAppearsInFuncArgs6() throws Exception {
        // test that col on its own works
        assertMemoryLeak(() -> {
            execute("create table y ( x int );");
            final String query = "select x1 from (select x x1 from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x AS x1]
                              Scan
                                table: y
                                columns: [x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [x AS x1]
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasForFirstAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [first(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS ts1]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasForLastAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [last(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS ts1]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasForMaxAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [max(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS ts1]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testAliasForMinAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [min(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS ts1]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testConstantInGroupByDoesNotPreventOptimisation() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table hits (
                      URL string, ts timestamp
                    ) timestamp(ts) partition by day wal""");

            execute("insert into hits (URL, ts) values ('abc', 0), ('abc', 1), ('def', 2), ('ghi', 3)");
            drainWalQueue();

            String q1 = "SELECT 1, URL, COUNT(*) AS c FROM hits ORDER BY c DESC LIMIT 10;";
            String q2 = "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10;";
            String q3 = "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY URL, 1 ORDER BY c DESC LIMIT 10;";
            String q4 = "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, 2 ORDER BY c DESC LIMIT 10;";

            String expectedSql = """
                    1\tURL\tc
                    1\tabc\t2
                    1\tdef\t1
                    1\tghi\t1
                    """;
            String expectedPlan = """
                    Long Top K lo: 10
                      keys: [c desc]
                        VirtualRecord
                          functions: [1,URL,c]
                            Async Group By workers: 1
                              keys: [URL]
                              values: [count(*)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: hits
                    """;

            assertQuery(q1)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedSql);
            assertQuery(q2)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedSql);
            assertQuery(q3)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedSql);
            assertQuery(q4)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedSql);

            assertQuery(q1)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Top K          |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | hits  |       1 |
                            -------------------------------------------
                            
                              0 - columns: [1 AS 1, URL, c]
                              1 - keys: [c desc]
                                  limit: 10
                              2 - keys: [URL]
                                  values: [count() AS c]
                            
                            Note
                              - operation 0 computes the rows the sort below it emits
                            """)
                    .assertsPlan(expectedPlan);
            assertQuery(q2)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Top K          |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | hits  |       1 |
                            -------------------------------------------
                            
                              0 - columns: [1 AS 1, URL, c]
                              1 - keys: [c desc]
                                  limit: 10
                              2 - keys: [URL]
                                  values: [count() AS c]
                            
                            Note
                              - operation 0 computes the rows the sort below it emits
                            """)
                    .assertsPlan(expectedPlan);
            assertQuery(q3)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Top K          |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | hits  |       1 |
                            -------------------------------------------
                            
                              0 - columns: [1 AS 1, URL, c]
                              1 - keys: [c desc]
                                  limit: 10
                              2 - keys: [URL]
                                  values: [count() AS c]
                            
                            Note
                              - operation 0 computes the rows the sort below it emits
                            """)
                    .assertsPlan(expectedPlan);
            assertQuery(q4)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Top K          |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | hits  |       1 |
                            -------------------------------------------
                            
                              0 - columns: [1 AS 1, URL, c]
                              1 - keys: [c desc]
                                  limit: 10
                              2 - keys: [URL]
                                  values: [count() AS c]
                            
                            Note
                              - operation 0 computes the rows the sort below it emits
                            """)
                    .assertsPlan(expectedPlan);

        });
    }

    @Test
    public void testDuplicateColumnsInWindowModel() throws Exception {
        execute("create table cpu_ts ( hostname symbol, usage_system double, ts timestamp) timestamp(ts);");
        execute("insert into cpu_ts select rnd_symbol('A', 'B', 'C'), x, x::timestamp from long_sequence(3)");
        String q1 = "select rank() over(), t1.usage_system, t1.usage_system from cpu_ts t1 join cpu_ts t2 on t1.ts > t2.ts";

        assertQuery(q1)
                .noLeakCheck()
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation              | Table  | Workers |
                        --------------------------------------------------
                        |  0 | Projection             |        |       1 |
                        |  1 | └─Window               |        |       1 |
                        |  2 |   └─Projection         |        |       1 |
                        |* 3 |     └─Filter           |        |       1 |
                        |  4 |       └─Cross Join     |        |       1 |
                        |  5 |         ├─Table Scan   | cpu_ts |       1 |
                        |  6 |         └─Build        |        |       1 |
                        |  7 |           └─Table Scan | cpu_ts |       1 |
                        --------------------------------------------------
                        
                          0 - columns: [rank, t1.usage_system, t1.usage_system AS usage_system1]
                          1 - functions: [rank()]
                              frame: range between unbounded preceding and current row
                          2 - columns: [t1.usage_system]
                          3 - filter: t1.ts > t2.ts
                        """)
                .assertsPlan("""
                        Window
                          functions: [rank() over ()]
                            SelectedRecord
                                Filter filter: t2.ts<t1.ts
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                        """);
        assertQuery(q1)
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        rank\tusage_system\tusage_system1
                        1\t2.0\t2.0
                        1\t3.0\t3.0
                        1\t3.0\t3.0
                        """);

        String q2 = "select rank() over(partition by t1.hostname order by t1.ts), t2.usage_system, t2.usage_system from cpu_ts t1 join cpu_ts t2 on t1.ts > t2.ts";

        assertQuery(q2)
                .noLeakCheck()
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation              | Table  | Workers |
                        --------------------------------------------------
                        |  0 | Projection             |        |       1 |
                        |  1 | └─Window               |        |       1 |
                        |  2 |   └─Projection         |        |       1 |
                        |* 3 |     └─Filter           |        |       1 |
                        |  4 |       └─Cross Join     |        |       1 |
                        |  5 |         ├─Table Scan   | cpu_ts |       1 |
                        |  6 |         └─Build        |        |       1 |
                        |  7 |           └─Table Scan | cpu_ts |       1 |
                        --------------------------------------------------
                        
                          0 - columns: [rank, t2.usage_system, t2.usage_system AS usage_system1]
                          1 - functions: [rank()]
                              partition by: [t1.hostname]
                              order by: [t1.ts]
                              frame: range between unbounded preceding and current row
                          2 - columns: [t1.hostname, t1.ts, t2.usage_system AS usage_system1]
                          3 - filter: t1.ts > t2.ts
                        """)
                .assertsPlan("""
                        Window
                          functions: [rank() over (partition by [hostname])]
                            SelectedRecord
                                Filter filter: t2.ts<t1.ts
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                        """);
        assertQuery(q2)
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        rank\tusage_system\tusage_system1
                        1\t1.0\t1.0
                        1\t1.0\t1.0
                        1\t2.0\t2.0
                        """);

        // useInnerModel
        String q3 = "select rank() over(partition by t1.hostname order by t1.ts), t2.usage_system, t2.usage_system, t1.usage_system + 10 from cpu_ts t1 join cpu_ts t2 on t1.ts > t2.ts";

        assertQuery(q3)
                .noLeakCheck()
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation              | Table  | Workers |
                        --------------------------------------------------
                        |  0 | Projection             |        |       1 |
                        |  1 | └─Window               |        |       1 |
                        |  2 |   └─Projection         |        |       1 |
                        |* 3 |     └─Filter           |        |       1 |
                        |  4 |       └─Cross Join     |        |       1 |
                        |  5 |         ├─Table Scan   | cpu_ts |       1 |
                        |  6 |         └─Build        |        |       1 |
                        |  7 |           └─Table Scan | cpu_ts |       1 |
                        --------------------------------------------------
                        
                          0 - columns: [rank, t2.usage_system, t2.usage_system AS usage_system1, column]
                          1 - functions: [rank()]
                              partition by: [t1.hostname]
                              order by: [t1.ts]
                              frame: range between unbounded preceding and current row
                          2 - columns: [t2.usage_system, t1.usage_system + 10 AS column, t1.hostname, t1.ts]
                          3 - filter: t1.ts > t2.ts
                        """)
                .assertsPlan("""
                        Window
                          functions: [rank() over (partition by [hostname])]
                            VirtualRecord
                              functions: [memoize(t2.usage_system),t1.usage_system+10,t1.hostname,t1.ts]
                                Filter filter: t2.ts<t1.ts
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                        """);
        assertQuery(q3)
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        rank\tusage_system\tusage_system1\tcolumn
                        1\t1.0\t1.0\t12.0
                        1\t1.0\t1.0\t13.0
                        1\t2.0\t2.0\t13.0
                        """);
    }

    @Test
    public void testFilterOnComputedOutputReadsNoColumnOfItsName() throws Exception {
        // A filter on an output the SELECT computes filters the computed value, so the scan reads what the expression
        // of the output reads, and not the column of the table named like the output.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a INT, b INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES (0, 'k1', 1, 20), (0, 'k2', 3, 0), (3_600_000_000, 'k1', 2, 10)");

            final String groupByQuery = "SELECT * FROM (SELECT k, count() b FROM x GROUP BY k) WHERE b > 1";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(groupByQuery)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [k, b]
                              Filter
                                predicate: b > 1
                                Aggregate
                                  keys: [k]
                                  values: [count() AS b]
                                  Scan
                                    table: x
                                    columns: [k]
                            """));
            assertQuery(groupByQuery)
                    .noLeakCheck()
                    .returns("""
                            k\tb
                            k1\t2
                            """);

            final String sampleByQuery = "SELECT * FROM (SELECT ts, sum(a) b FROM x SAMPLE BY 1h) WHERE b > 3";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(sampleByQuery)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts, b]
                              Sort
                                keys: [ts]
                                Project
                                  columns: [ts, b]
                                  Filter
                                    predicate: b > 3
                                    Aggregate
                                      keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                      values: [sum(a) AS b]
                                      Scan
                                        table: x
                                        columns: [ts, a]
                            """));
            assertQuery(sampleByQuery)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tb
                            1970-01-01T00:00:00.000000Z\t4
                            """);

            final String virtualQuery = "SELECT * FROM (SELECT k, a * 10 b FROM x) WHERE b > 25";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(virtualQuery)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [k, b]
                              Filter
                                predicate: b > 25
                                Project
                                  columns: [k, a * 10 AS b]
                                  Scan
                                    table: x
                                    columns: [k, a]
                            """));
            assertQuery(virtualQuery)
                    .noLeakCheck()
                    .returns("""
                            k\tb
                            k2\t30
                            """);
        });
    }

    @Test
    public void testFilterOnJoinOutputReadsNoColumnOfOtherTable() throws Exception {
        // A filter cannot move below LATEST ON over a join, so it stays with the SELECT above it and filters an output
        // of that SELECT: a is the output that reads a of t2. The scans read that column, and not the column a of t1,
        // which no output reads.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (ts TIMESTAMP, k SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (k SYMBOL, a INT)");
            // the latest row of k1 has a = 20 in t1 and a = 1 in t2, that of k2 a = 30 in t1 and a = 2 in t2
            execute("INSERT INTO t1 VALUES (0, 'k1', 10), (3_600_000_000, 'k1', 20), (0, 'k2', 30)");
            execute("INSERT INTO t2 VALUES ('k1', 1), ('k2', 2)");

            final String latestQuery = "SELECT * FROM (SELECT t1.ts, t1.k, t2.a FROM t1 JOIN t2 ON (k) LATEST ON ts PARTITION BY k) WHERE a = 1";
            assertQuery(latestQuery)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [t1.ts, t1.k, t2.a]
                              Join
                                Master t1
                                  LatestBy
                                    keys: [t1.k]
                                    timestamp: t1.ts
                                    Scan
                                      table: t1
                                      columns: [ts, k]
                                INNER t2
                                  keys: [t2.k = t1.k]
                                  Filter
                                    predicate: t2.a = 1
                                    Scan
                                      table: t2
                                      columns: [k, a]
                            """);
            // The light INNER hash join hashes the input it finds smaller, and so keeps the order of neither: the query has
            // no designated timestamp.
            assertQuery(latestQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ts\tk\ta
                            1970-01-01T01:00:00.000000Z\tk1\t1
                            """);

            // a = 2 drops the rows that the LEFT JOIN NULL-extends, so it runs as an INNER JOIN
            final String leftQuery = "SELECT * FROM (SELECT t1.ts, t1.k, t2.a FROM t1 LEFT JOIN t2 ON (k) LATEST ON ts PARTITION BY k) WHERE a = 2";
            assertQuery(leftQuery)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [t1.ts, t1.k, t2.a]
                              Join
                                Master t1
                                  LatestBy
                                    keys: [t1.k]
                                    timestamp: t1.ts
                                    Scan
                                      table: t1
                                      columns: [ts, k]
                                INNER t2
                                  keys: [t2.k = t1.k]
                                  Filter
                                    predicate: t2.a = 2
                                    Scan
                                      table: t2
                                      columns: [k, a]
                            """);
            assertQuery(leftQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ts\tk\ta
                            1970-01-01T00:00:00.000000Z\tk2\t2
                            """);

            final String cteQuery = "WITH l AS (SELECT t1.ts, t1.k, t2.a FROM t1 JOIN t2 ON (k) LATEST ON ts PARTITION BY k) SELECT k, a FROM l WHERE a = 1";
            assertQuery(cteQuery)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [t1.k, t2.a]
                              Join
                                Master t1
                                  LatestBy
                                    keys: [t1.k]
                                    timestamp: #0
                                    Scan
                                      table: t1
                                      columns: [k]
                                INNER t2
                                  keys: [t2.k = t1.k]
                                  Filter
                                    predicate: t2.a = 1
                                    Scan
                                      table: t2
                                      columns: [k, a]
                            """);
            assertQuery(cteQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\ta
                            k1\t1
                            """);

            // The output of the first table: the scans read a of t1, which the output reads, and not a of t2.
            final String firstTableQuery = "SELECT * FROM (SELECT t1.ts, t1.k, t1.a FROM t1 JOIN t2 ON (k) LATEST ON ts PARTITION BY k) WHERE a = 20";
            assertQuery(firstTableQuery)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [t1.ts, t1.k, t1.a]
                              Join
                                Master t1
                                  Filter
                                    predicate: t1.a = 20
                                    LatestBy
                                      keys: [t1.k]
                                      timestamp: t1.ts
                                      Scan
                                        table: t1
                                        columns: [ts, k, a]
                                INNER t2
                                  keys: [t2.k = t1.k]
                                  Scan
                                    table: t2
                                    columns: [k]
                            """);
            assertQuery(firstTableQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ts\tk\ta
                            1970-01-01T01:00:00.000000Z\tk1\t20
                            """);
        });
    }

    @Test
    public void testFilterOnOutputThatReadsNoColumnKeepsSampleByFill() throws Exception {
        // A SAMPLE BY with FILL fills its empty buckets with the fill values of the aggregates the query keeps of it. A
        // filter on an output that reads no column of the SAMPLE BY leaves it every column, so it still returns the
        // buckets it fills. Given only the one column its rows need, it would keep no aggregate and fill no bucket.
        // The new planner keeps no aggregate of the SAMPLE BY, and its fill still returns every bucket.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a LONG) TIMESTAMP(ts) PARTITION BY DAY");
            // rows in three of the six hourly buckets from the first one on
            execute("INSERT INTO x VALUES ('2024-01-01T00:10:00.000000Z', 'k1', 1), ('2024-01-01T03:10:00.000000Z', 'k2', 2), ('2024-01-01T05:10:00.000000Z', 'k1', 3)");
            final String sampleBy = "SELECT ts, sum(a) s, max(a) m FROM x SAMPLE BY 1h FILL(NULL, 0) ALIGN TO FIRST OBSERVATION";
            execute("CREATE VIEW v AS (SELECT 'src' label, ts, s, m FROM (" + sampleBy + "))");
            drainWalAndViewQueues();

            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery("SELECT count() FROM (SELECT 'c' b FROM (" + sampleBy + ")) WHERE b = 'c'")
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Fill
                                    values: []
                                    SampleBy
                                      period: 1h
                                      keys: [ts]
                                      values: []
                                      Scan
                                        table: x
                                        columns: [ts]
                            """));
            assertQuery("SELECT count() FROM (SELECT 'c' b FROM (" + sampleBy + ")) WHERE b = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n6\n");
            // a filter on the count of the buckets
            assertQuery("SELECT * FROM (SELECT count() n FROM (" + sampleBy + ")) WHERE n > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("n\n6\n");
            // a key of the SAMPLE BY, which fills the buckets of each key
            assertQuery("SELECT count() FROM (SELECT 'c' b FROM (SELECT ts, k, sum(a) s, max(a) m FROM x SAMPLE BY 1h FILL(NULL, 0) ALIGN TO FIRST OBSERVATION)) WHERE b = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n12\n");
            // LINEAR fills the buckets of a calendar-aligned SAMPLE BY too
            assertQuery("SELECT count() FROM (SELECT 'c' b FROM (SELECT ts, sum(a) s, max(a) m FROM x SAMPLE BY 1h FILL(LINEAR, 0))) WHERE b = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n6\n");
            // the SAMPLE BY on a side of a join
            assertQuery("SELECT count() FROM (SELECT 'c' b FROM (SELECT * FROM (" + sampleBy + ") s CROSS JOIN long_sequence(2) l)) WHERE b = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n12\n");
            // the SAMPLE BY on the right side of a join, and in a later branch of a set operation, which the sub-query
            // reaches through a model other than the one it reads first
            assertQuery("SELECT count() FROM (SELECT 'c' b FROM (SELECT s.ts, s.s FROM long_sequence(2) l CROSS JOIN (" + sampleBy + ") s)) WHERE b = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n12\n");
            assertQuery("SELECT count() FROM (SELECT 'c' b FROM (SELECT ts, a FROM x UNION ALL SELECT ts, s FROM (" + sampleBy + "))) WHERE b = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n9\n");
            // a read of a view that labels the buckets
            assertQuery("SELECT label FROM v WHERE label = 'src'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("label\nsrc\nsrc\nsrc\nsrc\nsrc\nsrc\n");
        });
    }

    @Test
    public void testFilterOnOutputThatReadsNoColumnOfSetOperation() throws Exception {
        // A branch of a set operation keeps the columns at the positions the first branch keeps. A filter on an output
        // that reads no column of the set operation gives the first branch the narrowest column, i, whose counterpart
        // a2 reads a1 of its own SELECT, so every branch keeps the column at the position of a1 too, in the order of
        // the SELECT, which computes a1 ahead of a2.
        // The new planner counts the rows of each branch without reading a column of it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (l LONG, i INT)");
            execute("INSERT INTO w VALUES (1, 2)");
            final String union = "SELECT l, i FROM w UNION ALL SELECT i + 1 AS a1, a1 + 1 AS a2 FROM w";
            execute("CREATE VIEW labelled AS (SELECT 'all' src, l FROM (" + union + "))");
            drainWalAndViewQueues();

            final String query = "SELECT count() FROM (SELECT 'c' AS label FROM (" + union + ")) WHERE label = 'c'";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: label = 'c'
                                Project
                                  columns: ['c' AS label]
                                  Union All
                                    Project
                                      columns: []
                                      Scan
                                        table: w
                                        columns: []
                                    Project
                                      columns: []
                                      Scan
                                        table: w
                                        columns: []
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
            // the set operation under a SELECT of its outputs
            assertQuery("SELECT count() FROM (SELECT 'c' AS label FROM (SELECT * FROM (" + union + "))) WHERE label = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
            assertQuery("SELECT count() FROM (SELECT 'c' AS label FROM (SELECT l, i FROM (" + union + "))) WHERE label = 'c'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
            // reads of a view that labels the rows of the set operation
            assertQuery("SELECT count() FROM labelled WHERE src = 'all'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
            assertQuery("SELECT src FROM labelled WHERE src = 'all'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("src\nall\nall\n");
            // a read that names the outputs, in either order
            assertQuery("SELECT i FROM (" + union + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("i\n2\n4\n");
            assertQuery("SELECT i, l FROM (" + union + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("i\tl\n2\t1\n4\t3\n");
        });
    }

    @Test
    public void testFilterOnOutputThatReadsNoColumnScansJoinColumnByItsTable() throws Exception {
        // The column a sub-query over a join keeps for its rows has the type the table of the join that holds it gives
        // it, and only the first table of the join holds the designated timestamp. A filter on a constant output named
        // like a column of the sub-query once made the scan read that column, an INT here, so a VARCHAR column of the
        // joined table would make the query slower than it was.
        // The new planner counts the rows of the join without reading a column of it: the scans read the join keys
        // alone.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE jx (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO jx VALUES ('2024-01-01T00:00:00.000000Z', 'k1'), ('2024-01-02T00:00:00.000000Z', 'k2')");
            execute("CREATE TABLE jy (k SYMBOL, v VARCHAR, ts VARCHAR, j INT)");
            execute("INSERT INTO jy VALUES ('k1', 'v1', 't1', 1), ('k1', 'v2', 't2', 2), ('k2', 'v3', 't3', 3)");
            // the INT of the joined table rather than the VARCHAR before it
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' j FROM (SELECT jy.v, jy.j FROM jx JOIN jy ON (k))) WHERE j = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: j = 'c'
                                Project
                                  columns: ['c' AS j]
                                  Project
                                    columns: []
                                    Join
                                      Master jx
                                        Scan
                                          table: jx
                                          columns: [k]
                                      INNER jy
                                        keys: [jy.k = jx.k]
                                        Scan
                                          table: jy
                                          columns: [k]
                            """,
                    3
            );
            // a VARCHAR of the joined table named like the designated timestamp of the first one is not that timestamp
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' j FROM (SELECT jy.ts, jy.j FROM jx JOIN jy ON (k))) WHERE j = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: j = 'c'
                                Project
                                  columns: ['c' AS j]
                                  Project
                                    columns: []
                                    Join
                                      Master jx
                                        Scan
                                          table: jx
                                          columns: [k]
                                      INNER jy
                                        keys: [jy.k = jx.k]
                                        Scan
                                          table: jy
                                          columns: [k]
                            """,
                    3
            );
            // the designated timestamp of the first table, which the SELECT renames
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' j FROM (SELECT jy.ts, jy.j, jx.ts ts1 FROM jx JOIN jy ON (k))) WHERE j = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: j = 'c'
                                Project
                                  columns: ['c' AS j]
                                  Project
                                    columns: []
                                    Join
                                      Master jx
                                        Scan
                                          table: jx
                                          columns: [k]
                                      INNER jy
                                        keys: [jy.k = jx.k]
                                        Scan
                                          table: jy
                                          columns: [k]
                            """,
                    3
            );
        });
    }

    @Test
    public void testFilterOnOutputThatReadsNoColumnScansNarrowestColumn() throws Exception {
        // The column a sub-query keeps for its rows is the narrowest one it takes as is, not the first: the scan reads
        // every value of it, and an array or VARCHAR value can cost many times what a LONG does, most of all in a
        // parquet partition. A filter on a constant output named like a column of the sub-query once made the scan read
        // that column, a LONG here, so the first column, an array, would make the query slower than it was.
        // The new planner counts the rows of the scan without reading a column of it, so the scan reads none.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (arr DOUBLE[], v VARCHAR, s STRING, bin BINARY, l256 LONG256, u UUID, l LONG, k SYMBOL, i INT, bo BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w VALUES
                    (ARRAY[1.0, 2.0], 'v1', 's1', NULL, NULL, NULL, 1, 'k1', 1, true, '2024-01-01T00:00:00.000000Z'),
                    (ARRAY[3.0], 'v2', 's2', NULL, NULL, NULL, 2, 'k2', 2, false, '2024-01-02T00:00:00.000000Z'),
                    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, '2024-01-03T00:00:00.000000Z')
                    """);
            // INT is narrower than LONG, and an array or a VARCHAR comes last
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT arr, v, l, i FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // the output is named like the LONG, which the scan reads rather than the VARCHAR before it
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' l FROM (SELECT v, l, l256 FROM w)) WHERE l = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: l = 'c'
                                Project
                                  columns: ['c' AS l]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // the first of the columns that are as narrow: SYMBOL and INT take four bytes each
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT l256, k, i FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // when every column varies in size, a VARCHAR before a STRING, a BINARY and an array
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT arr, bin, s, v FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // a STRING before a BINARY and an array
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT arr, bin, s FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // a BINARY before an array
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT arr, bin FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // the output is named like the VARCHAR, which the scan reads rather than the array before it
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' v FROM (SELECT arr, v FROM w)) WHERE v = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: v = 'c'
                                Project
                                  columns: ['c' AS v]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // the expression of the VARCHAR, rather than that of the array before it
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT array_sum(arr) a2, length(v) b FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // the designated timestamp when the sub-query selects it, even over a narrower column
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT bo, ts FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // the type of a column the sub-query takes from a sub-query of its own
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT arr, u, l FROM (SELECT arr, v, u, l FROM w))) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // a column of a type the optimiser has not resolved, which a sub-query under a LIMIT computes, comes after
            // one of a resolved type
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT x2, l FROM (SELECT i * 2 x2, l FROM w LIMIT 10))) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Limit
                                    lo: 10
                                    Scan
                                      table: w
                                      columns: []
                            """,
                    3
            );
            // swapped aliases across a SELECT_MODEL_NONE wrapper must not double-map column types:
            // outer "wide" maps to inner "narrow" (BYTE), which is narrower than outer "narrow" (VARCHAR)
            execute("CREATE TABLE swap_t (wide VARCHAR, narrow BYTE)");
            execute("INSERT INTO swap_t VALUES ('hello', 1)");
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT wide, narrow FROM (SELECT narrow AS wide, wide AS narrow FROM swap_t))) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: swap_t
                                    columns: []
                            """,
                    1
            );
        });
    }

    @Test
    public void testFilterOnOutputThatReadsNoColumnScansNarrowestComputedColumn() throws Exception {
        // A sub-query that takes no column as is keeps the column it computes from the fewest bytes of each row, rather
        // than every column. A filter on a constant output named like a column of the sub-query once made it compute
        // that column alone, a sum() of a LONG here, so computing every column, a max() of a VARCHAR included, would
        // make the query slower than it was.
        // The new planner computes no column of the sub-query, and counts the rows of the scan without reading a
        // column of it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (v VARCHAR, l LONG, i INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w VALUES
                    ('v1', 1, 1, 'k1', '2024-01-01T00:00:00.000000Z'),
                    ('v2', 2, 2, 'k2', '2024-01-02T00:00:00.000000Z'),
                    (NULL, NULL, NULL, NULL, '2024-01-03T00:00:00.000000Z')
                    """);
            // the expression of the INT, rather than those of the VARCHAR and the LONG
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT concat(v, 'z') v2, l + 1 b, i * 2 i2 FROM w)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: w
                                    columns: []
                            """,
                    3
            );
            // the aggregate of the LONG, rather than the max() of the VARCHAR
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' s FROM (SELECT max(v) m, sum(l) s FROM w)) WHERE s = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: s = 'c'
                                Project
                                  columns: ['c' AS s]
                                  Aggregate
                                    keys: []
                                    values: []
                                    Scan
                                      table: w
                                      columns: []
                            """,
                    1
            );
            // the sum() of the LONG, rather than the count_distinct() of the narrower INT, which hashes every value
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' s FROM (SELECT count_distinct(i) cd, sum(l) s FROM w)) WHERE s = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: s = 'c'
                                Project
                                  columns: ['c' AS s]
                                  Aggregate
                                    keys: []
                                    values: []
                                    Scan
                                      table: w
                                      columns: []
                            """,
                    1
            );
            // over a sub-query, which count() would leave every column, the aggregate that names a column
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' m FROM (SELECT count() n, max(v) m FROM (SELECT * FROM w))) WHERE m = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: m = 'c'
                                Project
                                  columns: ['c' AS m]
                                  Aggregate
                                    keys: []
                                    values: []
                                    Scan
                                      table: w
                                      columns: []
                            """,
                    1
            );
            // count() reads no column of the table, which gives its rows with no column
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' m FROM (SELECT max(v) m, count() n FROM w)) WHERE m = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: m = 'c'
                                Project
                                  columns: ['c' AS m]
                                  Aggregate
                                    keys: []
                                    values: []
                                    Scan
                                      table: w
                                      columns: []
                            """,
                    1
            );
            // the key, which every read computes, of a SAMPLE BY whose FILL fills no bucket, and no aggregate
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' s FROM (SELECT ts, sum(l) s, max(v) m FROM w SAMPLE BY 1d)) WHERE s = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: s = 'c'
                                Project
                                  columns: ['c' AS s]
                                  Aggregate
                                    keys: [timestamp_floor_utc('1d', ts, null, '00:00', null) AS ts]
                                    values: []
                                    Scan
                                      table: w
                                      columns: [ts]
                            """,
                    3
            );
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' s FROM (SELECT ts, sum(l) s, max(v) m FROM w SAMPLE BY 1d FILL(NONE))) WHERE s = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: s = 'c'
                                Project
                                  columns: ['c' AS s]
                                  Aggregate
                                    keys: [timestamp_floor_utc('1d', ts, null, '00:00', null) AS ts]
                                    values: []
                                    Scan
                                      table: w
                                      columns: [ts]
                            """,
                    3
            );
        });
    }

    @Test
    public void testFilterOnOutputThatReadsNoColumnScansOneColumn() throws Exception {
        // A filter on an output the SELECT computes from no column, such as a constant, stays with that SELECT, which
        // then gives the sub-query under it no column. The sub-query still has to produce its rows, which one of its
        // columns does: the designated timestamp when it selects it, or else the narrowest column it takes as is, see
        // testFilterOnOutputThatReadsNoColumnScansNarrowestColumn(). The scan reads that column alone, and not every
        // column of the table.
        // The new planner counts the rows of the scan without reading a column of it, so the scan reads none.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a INT, b DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES (0, 'k1', 1, 1.5), (3_600_000_000, 'k1', 2, 2.5), (0, 'k2', 3, 3.5)");
            // the designated timestamp comes last
            execute("CREATE TABLE y (k SYMBOL, a INT, b DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO y VALUES ('k1', 1, 1.5, 0), ('k2', 2, 2.5, 0)");
            // no designated timestamp
            execute("CREATE TABLE z (k SYMBOL, a INT, b DOUBLE)");
            execute("INSERT INTO z VALUES ('k1', 1, 1.5), ('k2', 2, 2.5)");
            execute("CREATE VIEW o1 AS (SELECT k, 'c' b FROM (SELECT * FROM x))");

            // the output b shadows b of x, which no output reads
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT k, 'c' b FROM (SELECT * FROM x)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT * FROM x)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT k, 'c' zz FROM (SELECT * FROM x)) WHERE zz = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: zz = 'c'
                                Project
                                  columns: ['c' AS zz]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            // a filter that cannot match leaves no row to count
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT k, 'c' b FROM (SELECT * FROM x)) WHERE b = 'd'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'd'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    0
            );
            // an aggregate that groups no keys computes its value from no column
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT count() b FROM (SELECT * FROM x)) WHERE b > 1",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b > 1
                                Aggregate
                                  keys: []
                                  values: [count() AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    1
            );
            assertOneColumnScan(
                    "SELECT count() FROM o1 WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    view: o1
                                    columns: []
                            """,
                    3
            );
            assertOneColumnScan(
                    "WITH s AS (SELECT * FROM x) SELECT count() FROM (SELECT k, 'c' b FROM s) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            // the designated timestamp, wherever the SELECT under the filtered one selects it
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT k, 'c' b FROM (SELECT * FROM y)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: y
                                    columns: []
                            """,
                    2
            );
            // the narrowest column the SELECT takes as is, the first of k and a, when it does not select the designated
            // timestamp
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT a * 2 a2, k, a FROM y)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: y
                                    columns: []
                            """,
                    2
            );
            // the keys of a GROUP BY, whose rows are its groups
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT k, sum(a) s FROM x GROUP BY k)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Aggregate
                                    keys: [k]
                                    values: []
                                    Scan
                                      table: x
                                      columns: [k]
                            """,
                    2
            );
            // the latest row of each key, which LATEST ON reads the key for
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT * FROM x LATEST ON ts PARTITION BY k)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  LatestBy
                                    keys: [k]
                                    timestamp: #0
                                    Scan
                                      table: x
                                      columns: [k]
                            """,
                    2
            );
            // a window function no output needs
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT ts, k, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM x)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            // every branch of the set operation scans the column at the same position
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT ts, k FROM x UNION ALL SELECT ts, k FROM y)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Union All
                                    Project
                                      columns: []
                                      Scan
                                        table: x
                                        columns: []
                                    Project
                                      columns: []
                                      Scan
                                        table: y
                                        columns: []
                            """,
                    5
            );
            // a value the statement declares
            assertOneColumnScan(
                    "DECLARE @z := 'c' SELECT count() FROM (SELECT k, @z b FROM (SELECT * FROM x)) WHERE b = @z",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            // the designated timestamp a SELECT over a join takes from a table of the join
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT y.k, x.ts FROM x JOIN y ON (k))) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Project
                                    columns: []
                                    Join
                                      Master x
                                        Scan
                                          table: x
                                          columns: [k]
                                      INNER y
                                        keys: [y.k = x.k]
                                        Scan
                                          table: y
                                          columns: [k]
                            """,
                    3
            );
            // the narrowest column the SELECT takes as is, the first of k and a, when the table has no designated
            // timestamp
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT * FROM z)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: z
                                    columns: []
                            """,
                    2
            );
            // The table itself gives its rows with no column, and a SELECT that computes every column it selects keeps
            // the one it computes from the fewest bytes, see testFilterOnOutputThatReadsNoColumnScansNarrowestComputedColumn().
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM x) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT 'c' b FROM (SELECT a * 2 a2, b + 1 b1 FROM x)) WHERE b = 'c'",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Filter
                                predicate: b = 'c'
                                Project
                                  columns: ['c' AS b]
                                  Scan
                                    table: x
                                    columns: []
                            """,
                    3
            );
            // A filter that names no column stays with a model that only passes the rows of the sub-query on, and
            // reads no output of a SELECT: it leaves the sub-query as a read without the filter does.
            assertOneColumnScan(
                    "SELECT count() FROM (SELECT * FROM x) WHERE 1 = 1",
                    """
                            Aggregate
                              keys: []
                              values: [count() AS count]
                              Scan
                                table: x
                                columns: []
                            """,
                    3
            );
        });
    }

    @Test
    public void testFilterOnRenamedColumnAboveLatestOn() throws Exception {
        // A filter cannot move below LATEST ON, so it stays with the SELECT above it and filters the output of that
        // SELECT: a is the output that reads b. The scan reads b for it, and not the column a, which no output reads.
        assertMemoryLeak(() -> {
            for (String index : new String[]{"", ", INDEX(k)"}) {
                execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a INT, b INT)" + index + " TIMESTAMP(ts) PARTITION BY DAY");
                // the latest row of k1 has a = 2 and b = 1, that of k2 a = 1 and b = 2
                execute("INSERT INTO x VALUES (0, 'k1', 1, 2), (3_600_000_000, 'k1', 2, 1), (0, 'k2', 2, 1), (3_600_000_000, 'k2', 1, 2)");

                final String query = "SELECT * FROM (SELECT ts, k, b AS a FROM x LATEST ON ts PARTITION BY k) WHERE a = 1";
                // Legacy logical-plan golden (BATCH runs extra logical rewrites)
                withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Project
                                  columns: [ts, k, b AS a]
                                  Filter
                                    predicate: b = 1
                                    LatestBy
                                      keys: [k]
                                      timestamp: ts
                                      Scan
                                        table: x
                                        columns: [ts, k, b]
                                """));
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tk\ta
                                1970-01-01T01:00:00.000000Z\tk1\t1
                                """);

                final String subQueryQuery = "SELECT * FROM (SELECT ts, k, b AS a FROM (SELECT ts, k, a, b FROM x) s LATEST ON ts PARTITION BY k) WHERE a = 1";
                // Legacy logical-plan golden (BATCH runs extra logical rewrites)
                withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(subQueryQuery)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Project
                                  columns: [ts, k, b AS a]
                                  Filter
                                    predicate: b = 1
                                    LatestBy
                                      keys: [k]
                                      timestamp: ts
                                      Project
                                        columns: [ts, k, b]
                                        Scan
                                          table: x
                                          columns: [ts, k, b]
                                """));
                // LATEST ON over a sub-query keeps no designated timestamp
                assertQuery(subQueryQuery)
                        .noLeakCheck()
                        .returns("""
                                ts\tk\ta
                                1970-01-01T01:00:00.000000Z\tk1\t1
                                """);

                // The filter also names k, the output the SELECT takes from the column of the same name: the scan reads
                // k for that output.
                final String keyQuery = "SELECT * FROM (SELECT ts, k, b AS a FROM x LATEST ON ts PARTITION BY k) WHERE a = 1 OR k = 'k2' ORDER BY k";
                // Legacy logical-plan golden (BATCH runs extra logical rewrites)
                withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(keyQuery)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Project
                                  columns: [ts, k, a]
                                  Sort
                                    keys: [k]
                                    Project
                                      columns: [ts, k, b AS a]
                                      Filter
                                        predicate: or(b = 1, k = 'k2')
                                        LatestBy
                                          keys: [k]
                                          timestamp: ts
                                          Scan
                                            table: x
                                            columns: [ts, k, b]
                                """));
                assertQuery(keyQuery)
                        .noLeakCheck()
                        .returns("""
                                ts\tk\ta
                                1970-01-01T01:00:00.000000Z\tk1\t1
                                1970-01-01T01:00:00.000000Z\tk2\t2
                                """);

                // A filter that a LIMIT keeps out of the SELECT stays with the model above it, which does not project:
                // the filter names the columns of the SELECT, which takes a, the first, from b of its own model.
                final String limitQuery = "SELECT * FROM (SELECT ts, k, b AS a FROM x LATEST ON ts PARTITION BY k LIMIT 10) l WHERE a = 1";
                // Legacy logical-plan golden (BATCH runs extra logical rewrites)
                withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(limitQuery)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Project
                                  columns: [ts, k, a]
                                  Filter
                                    predicate: a = 1
                                    Limit
                                      lo: 10
                                      Project
                                        columns: [ts, k, b AS a]
                                        LatestBy
                                          keys: [k]
                                          timestamp: ts
                                          Scan
                                            table: x
                                            columns: [ts, k, b]
                                """));
                assertQuery(limitQuery)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tk\ta
                                1970-01-01T01:00:00.000000Z\tk1\t1
                                """);

                // The same for an output the SELECT computes: a reads b, and the scan reads no column a.
                final String computedQuery = "SELECT * FROM (SELECT ts, k, b + 0 AS a FROM x LATEST ON ts PARTITION BY k) WHERE a = 1";
                // Legacy logical-plan golden (BATCH runs extra logical rewrites)
                withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(computedQuery)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Project
                                  columns: [ts, k, a]
                                  Filter
                                    predicate: a = 1
                                    Project
                                      columns: [ts, k, b + 0 AS a]
                                      LatestBy
                                        keys: [k]
                                        timestamp: ts
                                        Scan
                                          table: x
                                          columns: [ts, k, b]
                                """));
                assertQuery(computedQuery)
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tk\ta
                                1970-01-01T01:00:00.000000Z\tk1\t1
                                """);

                // the output a reads b and the output b reads a: the filter reads the output a, so only k1 passes
                assertQuery("SELECT * FROM (SELECT ts, k, b AS a, a AS b FROM x LATEST ON ts PARTITION BY k) WHERE a = 1")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tk\ta\tb
                                1970-01-01T01:00:00.000000Z\tk1\t1\t2
                                """);
                final String cteQuery = "WITH l AS (SELECT ts, k, b AS a FROM x LATEST ON ts PARTITION BY k) SELECT k, a FROM l WHERE a = 2";
                // Legacy logical-plan golden (BATCH runs extra logical rewrites)
                withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(cteQuery)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Project
                                  columns: [k, b AS a]
                                  Filter
                                    predicate: b = 2
                                    LatestBy
                                      keys: [k]
                                      timestamp: #0
                                      Scan
                                        table: x
                                        columns: [k, b]
                                """));
                assertQuery(cteQuery)
                        .noLeakCheck()
                        .returns("""
                                k\ta
                                k2\t2
                                """);
                execute("DROP TABLE x");
            }
        });
    }

    @Test
    public void testFirstAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testFirstAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(x) from y";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(x) AS FIRST]
                                Scan
                                  table: y
                                  columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(x) AS FIRST]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [first(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testFirstLastTimestampFunctionAsArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            String queryTemplate = "select dateadd('m', -15, %s(ts)) from y";
            String[] functions = {"first", "last", "min", "max"};
            String[] scanDirection = {"forward", "backward", "forward", "backward"};
            String planTemplate = """
                    VirtualRecord
                      functions: [dateadd('m',-15,%1$s)]
                        Timestamp Endpoint
                          value: %1$s(ts)
                            Limit value: 1 skip-rows: 0 take-rows: 0
                                PageFrame
                                    Row %2$s scan
                                    Frame %2$s scan on: y
                    """;
            String ascLogicalPlanTemplate = """
                    Project
                      columns: [dateadd('m', -15, %1$s) AS dateadd]
                      Aggregate
                        keys: []
                        values: [%1$s(ts) AS %1$s]
                        Limit
                          lo: 1
                          Scan
                            table: y
                            columns: [ts]
                    """;
            String descLogicalPlanTemplate = """
                    Project
                      columns: [dateadd('m', -15, %1$s) AS dateadd]
                      Aggregate
                        keys: []
                        values: [%1$s(ts) AS %1$s]
                        Limit
                          lo: 1
                          Sort
                            keys: [ts desc]
                            Scan
                              table: y
                              columns: [ts]
                    """;
            for (int i = 0; i < functions.length; i++) {
                String query = String.format(queryTemplate, functions[i]);
                assertQuery(query)
                        .noLeakCheck()
                        .assertsLogicalPlan(String.format(i % 2 == 1 ? descLogicalPlanTemplate : ascLogicalPlanTemplate, functions[i]));
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Projection       |       |       1 |
                                |  1 | └─Group By       |       |       1 |
                                |  2 |   └─Limit        |       |       1 |
                                |  3 |     └─Table Scan | y     |       1 |
                                -------------------------------------------
                                
                                  0 - columns: [dateadd('m', -15, %1$s)]
                                  1 - values: [%1$s(ts)]
                                  2 - limit: 1%2$s
                                """.formatted(functions[i], i % 2 == 1 ? "\n  3 - order: ts desc" : ""))
                        .assertsPlan(String.format(planTemplate, functions[i], scanDirection[i]));
            }
        });
    }

    @Test
    public void testFunctionColumnWithSameNameAsJoinModelColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (a INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t1 VALUES (1, 10, '2024-01-01T00:00:00.000000Z'), (2, 20, '2024-01-01T01:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES (1, 100, '2024-01-01T00:00:00.000000Z'), (2, 200, '2024-01-01T01:00:00.000000Z')");

            assertQuery("""
                    SELECT t1.a, coalesce(c, 0) c
                    FROM t1
                    JOIN t2 ON t1.a = t2.a
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc
                            1\t100
                            2\t200
                            """);
        });
    }

    @Test
    public void testFunctionMemoizationBasicColumnRefCount() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (a int, b double, c string)");
            execute("insert into x values(3, 1.0, 'a'), (1, 2.0, 'b')");
            final String query = "select a, b, a + b c1 from x order by  c1";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | x     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [c1]
                              1 - columns: [a, b, a + b AS c1]
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [c1]
                                VirtualRecord
                                  functions: [a,b,memoize(a+b)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc1
                            1\t2.0\t3.0
                            3\t1.0\t4.0
                            """);

            final String query2 = "select a_alias + 1, a_alias + 2 from (select a + 1 a_alias, b + 1 b1 from x) order by  b1";
            assertQuery(query2)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |  1 | └─Sort             |       |       1 |
                            |  2 |   └─Projection     |       |       1 |
                            |  3 |     └─Projection   |       |       1 |
                            |  4 |       └─Table Scan | x     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [column, column1]
                              1 - keys: [b1]
                              2 - columns: [a_alias + 1 AS column, a_alias + 2 AS column1, b1]
                              3 - columns: [a + 1 AS a_alias, b + 1 AS b1]
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Encode sort light
                                  keys: [b1]
                                    VirtualRecord
                                      functions: [a_alias+1,a_alias+2,b1]
                                        VirtualRecord
                                          functions: [memoize(a+1),b+1]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                            """);
            assertQuery(query2)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            column\tcolumn1
                            5\t6
                            3\t4
                            """);

            final String query3 = "select sum(a_alias + 1), sum(a_alias + 2) from (select a + 1 a_alias, b b1 from x)";
            assertQuery(query3)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | x     |       1 |
                            -----------------------------------------
                            
                              0 - values: [sum(a_alias + 1), sum(a_alias + 2) AS sum1]
                              1 - columns: [a + 1 AS a_alias]
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: false
                              values: [sum(a_alias+1),sum(a_alias+2)]
                                VirtualRecord
                                  functions: [memoize(a+1)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                            """);
            assertQuery(query3)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            sum\tsum1
                            8\t10
                            """);

            final String query4 = "select b1, a_alias from (select a + 1 a_alias, b b1 from x) where a_alias > 10";
            assertQuery(query4)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Table Scan | x     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [b AS b1, a + 1 AS a_alias]
                              1 - filter: a + 1 > 10
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: 10<a_alias
                                    VirtualRecord
                                      functions: [memoize(a+1),b]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                            """);
        });
    }

    @Test
    public void testFunctionMemoizationUnionModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (a int, b double)");
            execute("create table y (c int, d string)");
            assertQuery("select a1 + 1 , a1 + 2 from (select a + 1 a1 from x) union select a1 + 1 , a1 + 2 from (select c + 1 a1 from y) ")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Group By           |       |       1 |
                            |  1 | └─Union All        |       |       1 |
                            |  2 |   ├─Projection     |       |       1 |
                            |  3 |   │ └─Projection   |       |       1 |
                            |  4 |   │   └─Table Scan | x     |       1 |
                            |  5 |   └─Projection     |       |       1 |
                            |  6 |     └─Projection   |       |       1 |
                            |  7 |       └─Table Scan | y     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [column, column1]
                                  values: []
                              2 - columns: [a1 + 1 AS column, a1 + 2 AS column1]
                              3 - columns: [a + 1 AS a1]
                              5 - columns: [a1 + 1 AS column, a1 + 2 AS column1]
                              6 - columns: [c + 1 AS a1]
                            """)
                    .assertsPlan("""
                            Union
                                VirtualRecord
                                  functions: [a1+1,a1+2]
                                    VirtualRecord
                                      functions: [memoize(a+1)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                                VirtualRecord
                                  functions: [a1+1,a1+2]
                                    VirtualRecord
                                      functions: [memoize(c+1)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testHintsNotPropagatedToCte() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE left (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE right (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            String queryTemplate = """
                    WITH cte AS (SELECT %s * FROM left ASOF JOIN right ON sym)
                    SELECT %s * FROM cte
                    """;
            String planTemplate = """
                    SelectedRecord
                        AsOf Join %s
                          condition: right.sym=left.sym
                            PageFrame
                                Row forward scan
                                Frame forward scan on: left
                            PageFrame
                                Row forward scan
                                Frame forward scan on: right
                    """;
            // BATCH uses its own native Asof Join Frame Lookup and ignores LEGACY-only asof_dense / asof_linear hints.
            String batchPlan = """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Projection               |       |       1 |
                    |* 1 | └─Asof Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan           | left  |       1 |
                    |  3 |   └─Table Scan           | right |       1 |
                    ---------------------------------------------------
                    
                      0 - columns: [left.sym, left.ts, right.sym AS sym1, right.ts AS ts1]
                      1 - condition: left.sym = right.sym
                    
                    Note
                      - output ordered by ts
                    """;
            // Hint at the top level, must not affect CTE
            assertQuery(String.format(queryTemplate, "", "/*+ asof_dense(left right) */"))
                    .noLeakCheck()
                    .withBatchPlan(batchPlan)
                    .assertsPlan(String.format(planTemplate, "Fast"));
            // Hint in CTE, must apply
            assertQuery(String.format(queryTemplate, "/*+ asof_dense(left right) */", ""))
                    .noLeakCheck()
                    .withBatchPlan(batchPlan)
                    .assertsPlan(String.format(planTemplate, "Dense Single Symbol"));
            // Same hint at both levels, top-level hint uses wrong aliases. CTE hint must apply.
            assertQuery(String.format(queryTemplate, "/*+ asof_dense(left right) */", "/*+ asof_dense(a b) */"))
                    .noLeakCheck()
                    .withBatchPlan(batchPlan)
                    .assertsPlan(String.format(planTemplate, "Dense Single Symbol"));
            // Same hint at both levels, CTE hint uses wrong aliases. CTE hint must be visible, and have no effect.
            assertQuery(String.format(queryTemplate, "/*+ asof_dense(a b) */", "/*+ asof_dense(left right) */"))
                    .noLeakCheck()
                    .withBatchPlan(batchPlan)
                    .assertsPlan(String.format(planTemplate, "Fast"));
            // Two different hints at top level and CTE. If inherited, top-level hint would override the CTE one.
            // CTE hint must apply.
            assertQuery(String.format(queryTemplate, "/*+ asof_dense(left right) */", "/*+ asof_linear(left right) */"))
                    .noLeakCheck()
                    .withBatchPlan(batchPlan)
                    .assertsPlan(String.format(planTemplate, "Dense Single Symbol"));
            // Two different hints at top level and CTE. If inherited, top-level hint would be overridden by CTE hint.
            // CTE hint must apply.
            assertQuery(String.format(queryTemplate, "/*+ asof_linear(left right) */", "/*+ asof_dense(left right) */"))
                    .noLeakCheck()
                    .withBatchPlan(batchPlan)
                    .assertsPlan(String.format(planTemplate, "Light"));
        });
    }

    @Test
    public void testJoinAndUnionQueryWithJoinOnDesignatedTimestampColumnWithLastFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            execute("create table y1 ( x int, ts timestamp) timestamp(ts);");
            execute("create table y2 ( x int, ts timestamp) timestamp(ts);");
            for (String joinType : outerJoinTypes) {
                final String query = ("""
                        select  * from y\s
                        #JOIN_TYPE join\s
                        y1 on\s
                        y1.x = y.x
                        INNER join (select LAST(ts) from y2) as y2\s
                        on y2.LAST = y1.ts""").replaceAll("#JOIN_TYPE", joinType);
                String queryNew = query + " union \n" + query;
                // Legacy logical-plan golden (BATCH runs extra logical rewrites)
                withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(queryNew)
                        .noLeakCheck()
                        .assertsLogicalPlan("""
                                Union
                                  Project
                                    columns: [y.x, y.ts, y1.x AS x1, y1.ts AS ts1, y2.LAST]
                                    Join
                                      Master y
                                        Scan
                                          table: y
                                          columns: [x, ts]
                                      #JOIN_TYPE y1
                                        keys: [y1.x = y.x]
                                        Scan
                                          table: y1
                                          columns: [x, ts]
                                      INNER y2
                                        keys: [y2.LAST = y1.ts]
                                        Project
                                          columns: [LAST]
                                          Aggregate
                                            keys: []
                                            values: [last(ts) AS LAST]
                                            Limit
                                              lo: 1
                                              Sort
                                                keys: [ts desc]
                                                Scan
                                                  table: y2
                                                  columns: [ts]
                                  Project
                                    columns: [y.x, y.ts, y1.x AS x1, y1.ts AS ts1, y2.LAST]
                                    Join
                                      Master y
                                        Scan
                                          table: y
                                          columns: [x, ts]
                                      #JOIN_TYPE y1
                                        keys: [y1.x = y.x]
                                        Scan
                                          table: y1
                                          columns: [x, ts]
                                      INNER y2
                                        keys: [y2.LAST = y1.ts]
                                        Project
                                          columns: [LAST]
                                          Aggregate
                                            keys: []
                                            values: [last(ts) AS LAST]
                                            Limit
                                              lo: 1
                                              Sort
                                                keys: [ts desc]
                                                Scan
                                                  table: y2
                                                  columns: [ts]
                                """.replace("#JOIN_TYPE", joinType.toUpperCase())));
                // TODO: there's a forward scan on y2 whereas it should be a backward scan
                final String batchPlan = "full".equals(joinType)
                        ? """
                        -----------------------------------------------
                        | Id | Operation            | Table | Workers |
                        -----------------------------------------------
                        |  0 | Projection           |       |       1 |
                        |* 1 | └─Hash Join          |       |       1 |
                        |* 2 |   ├─Hash Full Join   |       |       1 |
                        |  3 |   │ ├─Table Scan     | y     |       1 |
                        |  4 |   │ └─Table Scan     | y1    |       1 |
                        |  5 |   └─Hash Build       |       |       1 |
                        |  6 |     └─Group By       |       |       1 |
                        |  7 |       └─Top K        |       |       1 |
                        |  8 |         └─Table Scan | y2    |       1 |
                        -----------------------------------------------
                        
                          0 - columns: [y.x, y.ts, y1.x AS x1, y1.ts AS ts1, y2.LAST]
                          1 - condition: y1.ts = y2.LAST
                          2 - condition: y.x = y1.x
                          6 - values: [last(ts) AS LAST]
                          7 - keys: [ts desc]
                              limit: 1
                        
                        Note
                          - operation 2 builds the input that reports fewer rows when it executes and probes the other
                        """
                        : """
                        -----------------------------------------------
                        | Id | Operation            | Table | Workers |
                        -----------------------------------------------
                        |  0 | Projection           |       |       1 |
                        |* 1 | └─Hash Join          |       |       1 |
                        |* 2 |   ├─Hash %-10s  |       |       1 |
                        |  3 |   │ ├─Table Scan     | y     |       1 |
                        |  4 |   │ └─Hash Build     |       |       1 |
                        |  5 |   │   └─Table Scan   | y1    |       1 |
                        |  6 |   └─Hash Build       |       |       1 |
                        |  7 |     └─Group By       |       |       1 |
                        |  8 |       └─Top K        |       |       1 |
                        |  9 |         └─Table Scan | y2    |       1 |
                        -----------------------------------------------
                        
                          0 - columns: [y.x, y.ts, y1.x AS x1, y1.ts AS ts1, y2.LAST]
                          1 - condition: y1.ts = y2.LAST
                          2 - condition: y.x = y1.x
                          7 - values: [last(ts) AS LAST]
                          8 - keys: [ts desc]
                              limit: 1%s
                        """.formatted(
                        "left".equals(joinType) ? "Left Join" : "Right Join",
                        "left".equals(joinType) ? "\n\nNote\n  - output ordered by ts" : ""
                );
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlan(batchPlan)
                        .assertsPlan("SelectedRecord\n" +
                                "    Hash Join Light\n" +
                                "      condition: y2.LAST=y1.ts\n" +
                                "        Hash #JOIN_TYPE Outer Join Light\n".replaceAll("#JOIN_TYPE", Character.toUpperCase(joinType.charAt(0)) + joinType.substring(1)) +
                                "          condition: y1.x=y.x\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Frame forward scan on: y\n" +
                                "            Hash\n" +
                                "                PageFrame\n" +
                                "                    Row forward scan\n" +
                                "                    Frame forward scan on: y1\n" +
                                "        Hash\n" +
                                "            Timestamp Endpoint\n" +
                                "              value: last(ts)\n" +
                                "                Async Top K lo: 1 workers: 1\n" +
                                "                  filter: null\n" +
                                "                  keys: [ts desc]\n" +
                                "                    PageFrame\n" +
                                "                        Row forward scan\n" +
                                "                        Frame forward scan on: y2\n");
            }
        });
    }

    @Test
    public void testJoinWithSingleCountDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y (x long, ts timestamp) timestamp(ts);");
            execute("create table y1 (x long, ts timestamp) timestamp(ts);");
            final String queryA = """
                    select * from y\s
                    inner join (select count_distinct(x) c from y1) as y1\s
                    on y.x = y1.c""";
            final String queryB = """
                    select * from y\s
                    inner join (select count(distinct x) c from y1) as y1\s
                    on y.x = y1.c""";

            assertQuery(queryA)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [y.x, y.ts, y1.c]
                              Join
                                Master y
                                  Scan
                                    table: y
                                    columns: [x, ts]
                                INNER y1
                                  keys: [y1.c = y.x]
                                  Project
                                    columns: [c]
                                    Aggregate
                                      keys: []
                                      values: [count() AS c]
                                      Aggregate
                                        keys: [x]
                                        values: []
                                        Filter
                                          predicate: null != x
                                          Scan
                                            table: y1
                                            columns: [x]
                            """);
            assertQuery(queryB)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [y.x, y.ts, y1.c]
                              Join
                                Master y
                                  Scan
                                    table: y
                                    columns: [x, ts]
                                INNER y1
                                  keys: [y1.c = y.x]
                                  Project
                                    columns: [c]
                                    Aggregate
                                      keys: []
                                      values: [count() AS c]
                                      Aggregate
                                        keys: [x]
                                        values: []
                                        Filter
                                          predicate: null != x
                                          Scan
                                            table: y1
                                            columns: [x]
                            """);

            String expectedPlan = """
                    SelectedRecord
                        Hash Join
                          condition: y1.c=y.x
                            PageFrame
                                Row forward scan
                                Frame forward scan on: y
                            Hash
                                Count
                                    Async JIT Group By workers: 1
                                      keys: [x]
                                      filter: x!=null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: y1
                    """;
            assertQuery(queryA)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | y     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Group By     |       |       1 |
                            |* 5 |       └─Table Scan | y1    |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [y.x, y.ts, y1.c]
                              1 - condition: y.x = y1.c
                              4 - values: [count() AS c]
                                  keys: [x]
                              5 - filter: null != x
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan(expectedPlan);
            assertQuery(queryB)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | y     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Group By     |       |       1 |
                            |* 5 |       └─Table Scan | y1    |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [y.x, y.ts, y1.c]
                              1 - condition: y.x = y1.c
                              4 - values: [count() AS c]
                                  keys: [x]
                              5 - filter: null != x
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan(expectedPlan);
        });
    }

    @Test
    public void testLastAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testLastAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(x) from y";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(x) AS LAST]
                                Scan
                                  table: y
                                  columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(x) AS LAST]
                              1 - limit: -1
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [last(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testMaxAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select max(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [max]
                              Aggregate
                                keys: []
                                values: [max(ts) AS max]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts)]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testMaxAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(x) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(x) AS MAX]
                                Scan
                                  table: y
                                  columns: [x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - values: [max(x) AS MAX]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [max(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testMinAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select min(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [min]
                              Aggregate
                                keys: []
                                values: [min(ts) AS min]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts)]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testMinAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(x) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(x) AS MIN]
                                Scan
                                  table: y
                                  columns: [x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - values: [min(x) AS MIN]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [min(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testMoveClausesIncrementsPositionCounter() throws Exception {
        // Regression test for a join-reordering bug: when a reorder moved
        // several join clauses from one table to another, only the first one
        // moved. The remaining clauses stayed behind, creating circular
        // dependencies in the join graph and causing query compilation to fail.
        // JoinOrderSolver owns join ordering now.
        //
        // The query uses three comma-joined tables with WHERE conditions:
        //   a.x = c.x AND b.y = c.y AND b.z = c.z
        //
        // Table c starts with all three clauses. Reordering moves the two
        // clauses referencing table b (b.y=c.y and b.z=c.z) off c. With the
        // bug, only b.y=c.y moved; b.z=c.z stayed on c, creating a cycle
        // between b and c that made the topological sort fail.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_a (x INT)");
            execute("CREATE TABLE tab_b (y INT, z INT)");
            execute("CREATE TABLE tab_c (x INT, y INT, z INT)");

            execute("""
                    INSERT INTO tab_a VALUES (1), (2), (3)
                    """);
            execute("""
                    INSERT INTO tab_b VALUES (10, 100), (20, 200), (10, 200)
                    """);
            execute("""
                    INSERT INTO tab_c VALUES (1, 10, 100), (2, 20, 200), (3, 10, 200), (1, 20, 200)
                    """);

            // Cross join with WHERE conditions -- reorders joins that carry
            // multiple clauses.
            String implicitJoinQuery = """
                    SELECT tab_a.x, tab_b.y, tab_b.z, tab_c.x AS cx, tab_c.y AS cy, tab_c.z AS cz
                    FROM tab_a
                    CROSS JOIN tab_b
                    CROSS JOIN tab_c
                    WHERE tab_a.x = tab_c.x
                      AND tab_b.y = tab_c.y
                      AND tab_b.z = tab_c.z
                    ORDER BY tab_a.x, tab_b.y, tab_b.z, tab_c.x
                    """;

            // Equivalent explicit join query for reference.
            String explicitJoinQuery = """
                    SELECT tab_a.x, tab_b.y, tab_b.z, tab_c.x AS cx, tab_c.y AS cy, tab_c.z AS cz
                    FROM tab_a
                    JOIN tab_c ON tab_a.x = tab_c.x
                    JOIN tab_b ON tab_b.y = tab_c.y AND tab_b.z = tab_c.z
                    ORDER BY tab_a.x, tab_b.y, tab_b.z, tab_c.x
                    """;

            String expected = """
                    x\ty\tz\tcx\tcy\tcz
                    1\t10\t100\t1\t10\t100
                    1\t20\t200\t1\t20\t200
                    2\t20\t200\t2\t20\t200
                    3\t10\t200\t3\t10\t200
                    """;

            assertQuery(explicitJoinQuery)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery(implicitJoinQuery)
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testNestedFirstFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select FIRST(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testNestedLastFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select LAST(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testNestedMaxFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select MAX(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(ts) AS MAX]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS MAX]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testNestedMinFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select MIN(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(ts) AS MIN]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS MIN]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testNestedUnionQueryOnForMinMaxFirstLastOnAggregateTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select FIRST(ts) from y union select LAST(ts) from y union select min(ts) from y  " +
                    "union select max(ts) from y)";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Union
                                Union
                                  Union
                                    Project
                                      columns: [FIRST]
                                      Aggregate
                                        keys: []
                                        values: [first(ts) AS FIRST]
                                        Limit
                                          lo: 1
                                          Scan
                                            table: y
                                            columns: [ts]
                                    Project
                                      columns: [LAST]
                                      Aggregate
                                        keys: []
                                        values: [last(ts) AS LAST]
                                        Limit
                                          lo: 1
                                          Sort
                                            keys: [ts desc]
                                            Scan
                                              table: y
                                              columns: [ts]
                                  Project
                                    columns: [min]
                                    Aggregate
                                      keys: []
                                      values: [min(ts) AS min]
                                      Limit
                                        lo: 1
                                        Scan
                                          table: y
                                          columns: [ts]
                                Project
                                  columns: [max]
                                  Aggregate
                                    keys: []
                                    values: [max(ts) AS max]
                                    Limit
                                      lo: 1
                                      Sort
                                        keys: [ts desc]
                                        Scan
                                          table: y
                                          columns: [ts]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            |  Id | Operation              | Table | Workers |
                            --------------------------------------------------
                            |   0 | Group By               |       |       1 |
                            |   1 | └─Union All            |       |       1 |
                            |   2 |   ├─Union All          |       |       1 |
                            |   3 |   │ ├─Union All        |       |       1 |
                            |   4 |   │ │ ├─Group By       |       |       1 |
                            |   5 |   │ │ │ └─Limit        |       |       1 |
                            |   6 |   │ │ │   └─Table Scan | y     |       1 |
                            |   7 |   │ │ └─Group By       |       |       1 |
                            |   8 |   │ │   └─Limit        |       |       1 |
                            |   9 |   │ │     └─Table Scan | y     |       1 |
                            |  10 |   │ └─Group By         |       |       1 |
                            |  11 |   │   └─Limit          |       |       1 |
                            |  12 |   │     └─Table Scan   | y     |       1 |
                            |  13 |   └─Group By           |       |       1 |
                            |  14 |     └─Limit            |       |       1 |
                            |  15 |       └─Table Scan     | y     |       1 |
                            --------------------------------------------------
                            
                               0 - keys: [FIRST]
                                   values: []
                               4 - values: [first(ts) AS FIRST]
                               5 - limit: 1
                               7 - values: [last(ts) AS LAST]
                               8 - limit: 1
                               9 - order: ts desc
                              10 - values: [min(ts)]
                              11 - limit: 1
                              13 - values: [max(ts)]
                              14 - limit: 1
                              15 - order: ts desc
                            """)
                    .assertsPlan("""
                            Union
                                Union
                                    Union
                                        Timestamp Endpoint
                                          value: first(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: y
                                        Timestamp Endpoint
                                          value: last(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: y
                                    Timestamp Endpoint
                                      value: min(ts)
                                        Limit value: 1 skip-rows: 0 take-rows: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                Timestamp Endpoint
                                  value: max(ts)
                                    Limit value: 1 skip-rows: 0 take-rows: 0
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testNonPrefixedAdviceFromDifferentTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table tab1 (
                        id int,
                        a int
                      );
                    """);

            execute("""
                    create table tab2 (
                        id int,
                        b int
                      );""");

            assertQuery("""
                    select a, b
                                from tab1 join tab2 on tab1.id = tab2.id
                                order by a, b""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | tab1  |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | tab2  |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [a, b]
                              1 - columns: [tab1.a, tab2.b]
                              2 - condition: tab1.id = tab2.id
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [a, b]
                                SelectedRecord
                                    Hash Join Light
                                      condition: tab2.id=tab1.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab1
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab2
                            """);
        });
    }

    @Test
    public void testNonPrefixedAdviceFromOneTableWithOrderingAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table tab1 (
                        id int,
                        a int,\
                        ts timestamp
                      ) timestamp(ts);
                    """);

            execute("""
                    create table tab2 (
                        id int,
                        b int,\
                        ts timestamp
                      ) timestamp(ts);""");

            // No top level sort needed, sort is by tab1.ts
            assertQuery("""
                    select tab1.id, tab1.ts as b
                    from tab1 join tab2 on tab1.id = tab2.id
                    order by b""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | tab1  |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | tab2  |       1 |
                            -------------------------------------------
                            
                              0 - columns: [tab1.id, tab1.ts AS b]
                              1 - condition: tab1.id = tab2.id
                            
                            Note
                              - output ordered by b
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: tab2.id=tab1.id
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tab1
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab2
                            """);
        });
    }

    @Test
    public void testNonPrefixedAdviceFromOneTableWithOrderingPosition() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table tab1 (
                        id int,
                        a int,\
                        ts timestamp
                      ) timestamp(ts);
                    """);

            execute("""
                    create table tab2 (
                        id int,
                        b int,\
                        ts timestamp
                      ) timestamp(ts);""");

            // No top level sort needed, sort is by tab1.ts
            assertQuery("""
                    select tab1.id, tab1.ts as b
                    from tab1 join tab2 on tab1.id = tab2.id
                    order by 2""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | tab1  |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | tab2  |       1 |
                            -------------------------------------------
                            
                              0 - columns: [tab1.id, tab1.ts AS b]
                              1 - condition: tab1.id = tab2.id
                            
                            Note
                              - output ordered by b
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: tab2.id=tab1.id
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tab1
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab2
                            """);
        });
    }

    @Test
    public void testNonPrefixedAdviceFromTheSameTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table tab1 (
                        id int,
                        a int
                      );
                    """);

            execute("""
                    create table tab2 (
                        id int,
                        b int
                      );""");

            assertQuery("""
                    select a, b
                    from tab1 join tab2 on tab1.id = tab2.id
                    order by a desc \
                    limit 10""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Top K              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | tab1  |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | tab2  |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [a desc]
                                  limit: 10
                              1 - columns: [tab1.a, tab2.b]
                              2 - condition: tab1.id = tab2.id
                            """)
                    .assertsPlan("""
                            Encode sort lo: 10
                              keys: [a desc]
                                SelectedRecord
                                    Hash Join Light
                                      condition: tab2.id=tab1.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab1
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab2
                            """);
        });
    }

    @Test
    public void testNonPrefixedAdviceFromTheSameTableWithTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table tab1 (
                        id int,
                        a int,
                        ts timestamp
                      ) timestamp(ts);
                    """);

            execute("""
                    create table tab2 (
                        id int,
                        b int
                      );""");

            assertQuery("""
                    select a, b
                    from tab1 join tab2 on tab1.id = tab2.id
                    order by a desc, ts \
                    limit 10""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Projection           |       |       1 |
                            |  1 | └─Top K              |       |       1 |
                            |  2 |   └─Projection       |       |       1 |
                            |* 3 |     └─Hash Join      |       |       1 |
                            |  4 |       ├─Table Scan   | tab1  |       1 |
                            |  5 |       └─Hash Build   |       |       1 |
                            |  6 |         └─Table Scan | tab2  |       1 |
                            -----------------------------------------------
                            
                              0 - columns: [a, b]
                              1 - keys: [a desc, ts]
                                  limit: 10
                              2 - columns: [tab1.a, tab2.b, tab1.ts]
                              3 - condition: tab1.id = tab2.id
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Encode sort lo: 10
                                  keys: [a desc, ts]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: tab2.id=tab1.id
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab1
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab2
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWithMultipleJoinsAndFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE 'WorkflowEvent' (
                      CreateDate timestamp,
                      Id uuid,
                      TenantId int,
                      UserId int,
                      EventTypeId int
                    ) timestamp (CreateDate) partition by hour wal;""");

            execute("""
                    CREATE TABLE 'WorkflowEventAction' (
                      CreateDate TIMESTAMP,
                      WorkflowEventId UUID,
                      ActionTypeId INT,
                      Message STRING
                    ) timestamp (CreateDate) PARTITION BY HOUR WAL;""");

            execute("insert into WorkflowEventAction (CreateDate, WorkflowEventId, ActionTypeId, Message) values" +
                    " ('2016-01-01T00:00:00Z', to_uuid(1, 1), 13, '2')");
            execute("insert into WorkflowEvent (CreateDate, Id, TenantId, UserId, EventTypeId) values ('2016-01-01T00:00:00Z', to_uuid(1, 1), 24024, 19, 1)");
            drainWalQueue();

            assertQuery("""
                    SELECT  1
                    FROM    WorkflowEvent el
                    
                    LEFT JOIN WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    LEFT JOIN    WorkflowEventAction ep
                      on    el.CreateDate = ep.CreateDate
                      and   el.Id = ep.WorkflowEventId
                      and   ep.ActionTypeId = 8
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= to_timestamp('2016-01-01T00:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')
                      and   el.CreateDate <= to_timestamp('2016-01-01T10:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------------------
                            | Id | Operation             | Table               | Workers |
                            --------------------------------------------------------------
                            |  0 | Projection            |                     |       1 |
                            |* 1 | └─Hash Left Join      |                     |       1 |
                            |* 2 |   ├─Hash Left Join    |                     |       1 |
                            |* 3 |   │ ├─Interval Scan   | WorkflowEvent       |       1 |
                            |  4 |   │ └─Hash Build      |                     |       1 |
                            |* 5 |   │   └─Interval Scan | WorkflowEventAction |       1 |
                            |  6 |   └─Hash Build        |                     |       1 |
                            |* 7 |     └─Interval Scan   | WorkflowEventAction |       1 |
                            --------------------------------------------------------------
                            
                              0 - columns: [1 AS 1]
                              1 - condition: el.CreateDate = ep.CreateDate AND el.Id = ep.WorkflowEventId
                              2 - condition: el.CreateDate = ep0.CreateDate AND el.Id = ep0.WorkflowEventId
                              3 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: el.UserId = 19 AND el.TenantId = 24024 AND el.EventTypeId = 1
                              5 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: ep0.ActionTypeId = 13 AND ep0.Message = '2'
                              7 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: ep.ActionTypeId = 8
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [1]
                                Hash Left Outer Join Light
                                  condition: ep.CreateDate=el.CreateDate and ep.WorkflowEventId=el.Id
                                  filter: ep.ActionTypeId=8
                                    Hash Left Outer Join Light
                                      condition: ep0.CreateDate=el.CreateDate and ep0.WorkflowEventId=el.Id
                                      filter: (ep0.ActionTypeId=13 and ep0.Message='2')
                                        Async JIT Filter workers: 1
                                          filter: (UserId=19 and TenantId=24024 and EventTypeId=1)
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: WorkflowEvent
                                                  intervals: [("2016-01-01T00:00:00.000000Z","2016-01-01T10:00:00.000000Z")]
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: WorkflowEventAction
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: WorkflowEventAction
                            """);

            assertQuery("""
                    SELECT  1
                    FROM    WorkflowEvent el
                    
                    Right JOIN WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    Right JOIN    WorkflowEventAction ep
                      on    el.CreateDate = ep.CreateDate
                      and   el.Id = ep.WorkflowEventId
                      and   ep.ActionTypeId = 8
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= to_timestamp('2016-01-01T00:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')
                      and   el.CreateDate <= to_timestamp('2016-01-01T10:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------------------
                            | Id | Operation             | Table               | Workers |
                            --------------------------------------------------------------
                            |  0 | Projection            |                     |       1 |
                            |* 1 | └─Hash Join           |                     |       1 |
                            |* 2 |   ├─Hash Join         |                     |       1 |
                            |* 3 |   │ ├─Interval Scan   | WorkflowEvent       |       1 |
                            |  4 |   │ └─Hash Build      |                     |       1 |
                            |* 5 |   │   └─Interval Scan | WorkflowEventAction |       1 |
                            |  6 |   └─Hash Build        |                     |       1 |
                            |* 7 |     └─Interval Scan   | WorkflowEventAction |       1 |
                            --------------------------------------------------------------
                            
                              0 - columns: [1 AS 1]
                              1 - condition: el.CreateDate = ep.CreateDate AND el.Id = ep.WorkflowEventId
                              2 - condition: el.CreateDate = ep0.CreateDate AND el.Id = ep0.WorkflowEventId
                              3 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: el.UserId = 19 AND el.TenantId = 24024 AND el.EventTypeId = 1
                              5 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: ep0.ActionTypeId = 13 AND ep0.Message = '2'
                              7 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: ep.ActionTypeId = 8
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [1]
                                Hash Join Light
                                  condition: ep.CreateDate=el.CreateDate and ep.WorkflowEventId=el.Id
                                    Hash Join Light
                                      condition: ep0.CreateDate=el.CreateDate and ep0.WorkflowEventId=el.Id
                                        Async JIT Filter workers: 1
                                          filter: (UserId=19 and TenantId=24024 and EventTypeId=1)
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: WorkflowEvent
                                                  intervals: [("2016-01-01T00:00:00.000000Z","2016-01-01T10:00:00.000000Z")]
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: (ActionTypeId=13 and Message='2')
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: WorkflowEventAction
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: ActionTypeId=8
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: WorkflowEventAction
                            """);

            assertQuery("""
                    SELECT  1
                    FROM    WorkflowEvent el
                    
                    FULL JOIN WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    FULL JOIN    WorkflowEventAction ep
                      on    el.CreateDate = ep.CreateDate
                      and   el.Id = ep.WorkflowEventId
                      and   ep.ActionTypeId = 8
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= to_timestamp('2016-01-01T00:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')
                      and   el.CreateDate <= to_timestamp('2016-01-01T10:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------------------
                            | Id | Operation             | Table               | Workers |
                            --------------------------------------------------------------
                            |  0 | Projection            |                     |       1 |
                            |* 1 | └─Hash Left Join      |                     |       1 |
                            |* 2 |   ├─Hash Left Join    |                     |       1 |
                            |* 3 |   │ ├─Interval Scan   | WorkflowEvent       |       1 |
                            |  4 |   │ └─Hash Build      |                     |       1 |
                            |* 5 |   │   └─Interval Scan | WorkflowEventAction |       1 |
                            |  6 |   └─Hash Build        |                     |       1 |
                            |* 7 |     └─Interval Scan   | WorkflowEventAction |       1 |
                            --------------------------------------------------------------
                            
                              0 - columns: [1 AS 1]
                              1 - condition: el.CreateDate = ep.CreateDate AND el.Id = ep.WorkflowEventId
                              2 - condition: el.CreateDate = ep0.CreateDate AND el.Id = ep0.WorkflowEventId
                              3 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: el.UserId = 19 AND el.TenantId = 24024 AND el.EventTypeId = 1
                              5 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: ep0.ActionTypeId = 13 AND ep0.Message = '2'
                              7 - intervals: CreateDate in [2016-01-01, 2016-01-01T10:00:00.000001Z)
                                  filter: ep.ActionTypeId = 8
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [1]
                                Hash Left Outer Join Light
                                  condition: ep.CreateDate=el.CreateDate and ep.WorkflowEventId=el.Id
                                  filter: ep.ActionTypeId=8
                                    Hash Left Outer Join Light
                                      condition: ep0.CreateDate=el.CreateDate and ep0.WorkflowEventId=el.Id
                                      filter: (ep0.ActionTypeId=13 and ep0.Message='2')
                                        Async JIT Filter workers: 1
                                          filter: (UserId=19 and TenantId=24024 and EventTypeId=1)
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: WorkflowEvent
                                                  intervals: [("2016-01-01T00:00:00.000000Z","2016-01-01T10:00:00.000000Z")]
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: WorkflowEventAction
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: WorkflowEventAction
                            """);

            assertQuery("""
                    SELECT  1
                    FROM    WorkflowEvent el
                    
                    JOIN    WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    join    WorkflowEventAction ep
                      on    el.CreateDate = ep.CreateDate
                      and   el.Id = ep.WorkflowEventId
                      and   ep.ActionTypeId = 8
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= to_timestamp('2016-01-01T00:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')
                      and   el.CreateDate <= to_timestamp('2016-01-01T10:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')""")
                    .noLeakCheck()
                    .assertsLogicalPlan(isBatchEngine() ? """
                            Project
                              columns: [1 AS 1]
                              Join
                                Master el
                                  Filter
                                    predicate: and(el.UserId = 19, el.TenantId = 24024, el.EventTypeId = 1, el.CreateDate >= 1451606400000000::TIMESTAMP, el.CreateDate <= 1451642400000000::TIMESTAMP)
                                    Scan
                                      table: WorkflowEvent
                                      columns: [CreateDate, Id, TenantId, UserId, EventTypeId]
                                INNER ep0
                                  keys: [ep0.CreateDate = el.CreateDate, ep0.WorkflowEventId = el.Id]
                                  Filter
                                    predicate: and(ep0.ActionTypeId = 13, ep0.Message = '2', ep0.CreateDate <= 1451642400000000::TIMESTAMP, ep0.CreateDate >= 1451606400000000::TIMESTAMP)
                                    Scan
                                      table: WorkflowEventAction
                                      columns: [CreateDate, WorkflowEventId, ActionTypeId, Message]
                                INNER ep
                                  keys: [ep.CreateDate = el.CreateDate, ep.WorkflowEventId = el.Id]
                                  Filter
                                    predicate: and(ep.ActionTypeId = 8, ep.CreateDate <= 1451642400000000::TIMESTAMP, ep.CreateDate >= 1451606400000000::TIMESTAMP)
                                    Scan
                                      table: WorkflowEventAction
                                      columns: [CreateDate, WorkflowEventId, ActionTypeId]
                            """ : """
                            Project
                              columns: [1 AS 1]
                              Join
                                Master el
                                  Filter
                                    predicate: and(el.UserId = 19, el.TenantId = 24024, el.EventTypeId = 1, el.CreateDate >= 1451606400000000::TIMESTAMP, el.CreateDate <= 1451642400000000::TIMESTAMP)
                                    Scan
                                      table: WorkflowEvent
                                      columns: [CreateDate, Id, TenantId, UserId, EventTypeId]
                                INNER ep0
                                  keys: [ep0.CreateDate = el.CreateDate, ep0.WorkflowEventId = el.Id]
                                  Filter
                                    predicate: and(ep0.ActionTypeId = 13, ep0.Message = '2')
                                    Scan
                                      table: WorkflowEventAction
                                      columns: [CreateDate, WorkflowEventId, ActionTypeId, Message]
                                INNER ep
                                  keys: [ep.CreateDate = el.CreateDate, ep.WorkflowEventId = el.Id]
                                  Filter
                                    predicate: ep.ActionTypeId = 8
                                    Scan
                                      table: WorkflowEventAction
                                      columns: [CreateDate, WorkflowEventId, ActionTypeId]
                            """);

            assertQuery("""
                    SELECT  1
                    FROM    WorkflowEvent el
                    
                    JOIN    WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    JOIN    WorkflowEventAction ep
                      on    el.CreateDate = ep.CreateDate
                      and   el.Id = ep.WorkflowEventId
                      and   ep.ActionTypeId = 8
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= to_timestamp('2016-01-01T00:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')\s
                      and   el.CreateDate <= to_timestamp('2016-01-01T10:00:00.000000', 'yyyy-MM-ddTHH:mm:ss.SSSUUU')""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("1\n");


            assertQuery("""
                    SELECT  *
                    FROM    WorkflowEvent el
                    
                    LEFT JOIN WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    LEFT JOIN WorkflowEventAction ep
                      on    el.CreateDate = ep.CreateDate
                      and   el.Id = ep.WorkflowEventId
                      and   ep.ActionTypeId = 8
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= '2016-01-01T00:00:00Z'
                      and   el.CreateDate <= '2016-01-01T10:00:00Z'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("CreateDate")
                    // LEFT preserves the master, so the master-only WHERE pushes into the el scan
                    // and the timestamp bounds prune it to an interval scan.
                    .withPlanContaining("Interval forward scan on: WorkflowEvent")
                    .withBatchPlanContaining("Interval Scan | WorkflowEvent")
                    .returns("""
                            CreateDate\tId\tTenantId\tUserId\tEventTypeId\tCreateDate1\tWorkflowEventId\tActionTypeId\tMessage\tCreateDate2\tWorkflowEventId1\tActionTypeId1\tMessage1
                            2016-01-01T00:00:00.000000Z\t00000000-0000-0001-0000-000000000001\t24024\t19\t1\t2016-01-01T00:00:00.000000Z\t00000000-0000-0001-0000-000000000001\t13\t2\t\t\tnull\t
                            """);

            assertQuery("""
                    SELECT  *
                    FROM    WorkflowEvent el
                    
                    RIGHT JOIN WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= '2016-01-01T00:00:00Z'
                      and   el.CreateDate <= '2016-01-01T10:00:00Z'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    // WHERE drops the rows that RIGHT NULL-extends on el, so the join runs as an INNER join and the timestamp
                    // bounds prune the el scan to an interval scan.
                    .withPlanContaining("Hash Join Light", "Interval forward scan on: WorkflowEvent")
                    .withPlanNotContaining("Filter filter:")
                    .withBatchPlanContaining("Hash Join", "Interval Scan | WorkflowEvent")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("""
                            CreateDate\tId\tTenantId\tUserId\tEventTypeId\tCreateDate1\tWorkflowEventId\tActionTypeId\tMessage
                            2016-01-01T00:00:00.000000Z\t00000000-0000-0001-0000-000000000001\t24024\t19\t1\t2016-01-01T00:00:00.000000Z\t00000000-0000-0001-0000-000000000001\t13\t2
                            """);

            // FULL NULL-extends el as RIGHT does, and WHERE drops those rows, so the join runs as a LEFT join on the same
            // interval scan. The single matched row is the only output (no NULL rows).
            assertQuery("""
                    SELECT  *
                    FROM    WorkflowEvent el
                    
                    FULL JOIN WorkflowEventAction ep0
                      ON    el.CreateDate = ep0.CreateDate
                      and   el.Id = ep0.WorkflowEventId
                      and   ep0.ActionTypeId = 13
                      and   ep0.Message = '2'
                    
                    WHERE   el.UserId = 19
                      and   el.TenantId = 24024
                      and   el.EventTypeId = 1
                      and   el.CreateDate >= '2016-01-01T00:00:00Z'
                      and   el.CreateDate <= '2016-01-01T10:00:00Z'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Left Outer Join Light", "Interval forward scan on: WorkflowEvent")
                    .withPlanNotContaining("Filter filter:")
                    .withBatchPlanContaining("Hash Left Join", "Interval Scan | WorkflowEvent")
                    .withBatchPlanNotContaining("Hash Full Join", "└─Filter")
                    .returns("""
                            CreateDate\tId\tTenantId\tUserId\tEventTypeId\tCreateDate1\tWorkflowEventId\tActionTypeId\tMessage
                            2016-01-01T00:00:00.000000Z\t00000000-0000-0001-0000-000000000001\t24024\t19\t1\t2016-01-01T00:00:00.000000Z\t00000000-0000-0001-0000-000000000001\t13\t2
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithAsOfJoin1() throws Exception {
        // Case when order by is one table and not timestamp first
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    ASOF JOIN t2 ON t1.s = t2.s
                    WHERE t1.ts in '2023-09-01T00:00:00.000Z' AND t1.ts <= '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.s, t1.ts
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: and(in(t1.ts, '2023-09-01T00:00:00.000Z'), t1.ts <= '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    ASOF t2
                                      keys: [t2.s = t1.s]
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Top K                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Interval Scan        | t1    |       1 |
                            |  4 |     └─Table Scan           | t2    |       1 |
                            -----------------------------------------------------
                            
                              0 - keys: [s, ts]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              2 - condition: t1.s = t2.s
                              3 - intervals: ts in 2023-09-01T00:00:00Z
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000
                              keys: [s, ts]
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: t2.s=t1.s
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T00:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithAsOfJoin2() throws Exception {
        // Case when order by is one table and timestamp first
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    ASOF JOIN t2 ON t1.s = t2.s
                    WHERE t1.ts in '2023-09-01T00:00:00.000Z' AND t1.ts <= '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.ts, t1.s
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [ts, s]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: and(in(t1.ts, '2023-09-01T00:00:00.000Z'), t1.ts <= '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    ASOF t2
                                      keys: [t2.s = t1.s]
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Top K                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Interval Scan        | t1    |       1 |
                            |  4 |     └─Table Scan           | t2    |       1 |
                            -----------------------------------------------------
                            
                              0 - keys: [ts, s]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              2 - condition: t1.s = t2.s
                              3 - intervals: ts in 2023-09-01T00:00:00Z
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000 partiallySorted: true
                              keys: [ts, s]
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: t2.s=t1.s
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T00:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithAsOfJoin3() throws Exception {
        // Case when order by is for more than one table prefix
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                        FROM t1
                        ASOF JOIN t2 ON t1.s = t2.s
                        WHERE t1.ts in '2023-09-01T00:00:00.000Z' AND t1.ts <= '2023-09-01T01:00:00.000Z'
                        ORDER BY t1.s, t2.ts
                        LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts1]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: and(in(t1.ts, '2023-09-01T00:00:00.000Z'), t1.ts <= '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    ASOF t2
                                      keys: [t2.s = t1.s]
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Top K                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Interval Scan        | t1    |       1 |
                            |  4 |     └─Table Scan           | t2    |       1 |
                            -----------------------------------------------------
                            
                              0 - keys: [s, ts1]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              2 - condition: t1.s = t2.s
                              3 - intervals: ts in 2023-09-01T00:00:00Z
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000
                              keys: [s, ts1]
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: t2.s=t1.s
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T00:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithAsOfJoin4() throws Exception {
        // Case when ordering by secondary table
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    ASOF JOIN t2 ON t1.s = t2.s
                    WHERE t1.ts in '2023-09-01T00:00:00.000Z' AND t1.ts <= '2023-09-01T01:00:00.000Z'
                    ORDER BY t2.s, t2.ts
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s1, ts1]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: and(in(t1.ts, '2023-09-01T00:00:00.000Z'), t1.ts <= '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    ASOF t2
                                      keys: [t2.s = t1.s]
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Top K                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Interval Scan        | t1    |       1 |
                            |  4 |     └─Table Scan           | t2    |       1 |
                            -----------------------------------------------------
                            
                              0 - keys: [s1, ts1]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              2 - condition: t1.s = t2.s
                              3 - intervals: ts in 2023-09-01T00:00:00Z
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000
                              keys: [s1, ts1]
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: t2.s=t1.s
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T00:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithAsOfJoin5() throws Exception {
        // Case when order by is one table and not timestamp first
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    ASOF JOIN t2 ON t1.s = t2.s
                    WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.s, t1.ts
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    ASOF t2
                                      keys: [t2.s = t1.s]
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Top K                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Interval Scan        | t1    |       1 |
                            |  4 |     └─Table Scan           | t2    |       1 |
                            -----------------------------------------------------
                            
                              0 - keys: [s, ts]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              2 - condition: t1.s = t2.s
                              3 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000
                              keys: [s, ts]
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: t2.s=t1.s
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithCrossJoin1a() throws Exception {
        // case when ordering by symbol, then timestamp - the symbol index scan walks each key across the page
        // frames of the interval, so it delivers the order and no sort sits above the join
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    CROSS JOIN t2
                    WHERE t1.ts in '2023-09-01T00:00:00.000Z' AND t1.ts <= '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.s, t1.ts
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: and(in(t1.ts, '2023-09-01T00:00:00.000Z'), t1.ts <= '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    CROSS t2
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |  2 |   └─Cross Join     |       |       1 |
                            |* 3 |     ├─Index Scan   | t1    |       1 |
                            |  4 |     └─Build        |       |       1 |
                            |  5 |       └─Table Scan | t2    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              3 - intervals: ts in 2023-09-01T00:00:00Z
                                  order: s, ts
                            """)
                    .assertsPlan("""
                            Limit value: 1000000 skip-rows-max: 0 take-rows-max: 1000000
                                SelectedRecord
                                    Cross Join
                                        SortedSymbolIndex
                                            Index forward scan on: s
                                              symbolOrder: asc
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T00:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithCrossJoin1b() throws Exception {
        // case when ordering by symbol, then timestamp - the symbol index scan walks each key across the page
        // frames of the interval, so it delivers the order and no sort sits above the join
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    CROSS JOIN t2
                    WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.s, t1.ts
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    CROSS t2
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |  2 |   └─Cross Join     |       |       1 |
                            |* 3 |     ├─Index Scan   | t1    |       1 |
                            |  4 |     └─Build        |       |       1 |
                            |  5 |       └─Table Scan | t2    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              3 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                                  order: s, ts
                            """)
                    .withPlan("""
                            Limit value: 1000000 skip-rows-max: 0 take-rows-max: 1000000
                                SelectedRecord
                                    Cross Join
                                        SortedSymbolIndex
                                            Index forward scan on: s
                                              symbolOrder: asc
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """)
                    .noRandomAccess()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithCrossJoin1c() throws Exception {
        // case when by columns from both tables - expect it to use the sort
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    CROSS JOIN t2
                    WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.s, t1.ts, t2.ts, t2.s
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts, ts1, s1]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    CROSS t2
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Top K               |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |  2 |   └─Cross Join      |       |       1 |
                            |* 3 |     ├─Interval Scan | t1    |       1 |
                            |  4 |     └─Build         |       |       1 |
                            |  5 |       └─Table Scan  | t2    |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [s, ts, ts1, s1]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              3 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000
                              keys: [s, ts, ts1, s1]
                                SelectedRecord
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithCrossJoin2() throws Exception {
        // case when ordering by just symbol - the symbol index scan walks each key across the page frames of the
        // interval, so it delivers the order and no sort sits above the join
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    CROSS JOIN t2
                    WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.s
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    CROSS t2
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |  2 |   └─Cross Join     |       |       1 |
                            |* 3 |     ├─Index Scan   | t1    |       1 |
                            |  4 |     └─Build        |       |       1 |
                            |  5 |       └─Table Scan | t2    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              3 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                                  order: s, ts
                            """)
                    .withPlan("""
                            Limit value: 1000000 skip-rows-max: 0 take-rows-max: 1000000
                                SelectedRecord
                                    Cross Join
                                        SortedSymbolIndex
                                            Index forward scan on: s
                                              symbolOrder: asc
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """)
                    .noRandomAccess()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithCrossJoin3() throws Exception {
        // case when ordering by timestamp, then symbol - we expect to not use the symbol index
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    CROSS JOIN t2
                    WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.ts, t1.s
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [ts, s]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    CROSS t2
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Top K               |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |  2 |   └─Cross Join      |       |       1 |
                            |* 3 |     ├─Interval Scan | t1    |       1 |
                            |  4 |     └─Build         |       |       1 |
                            |  5 |       └─Table Scan  | t2    |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [ts, s]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              3 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000 partiallySorted: true
                              keys: [ts, s]
                                SelectedRecord
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithCrossJoin4() throws Exception {
        // case when ordering by timestamp, then symbol - we expect to not use the symbol index
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    CROSS JOIN t2
                    WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.ts, t2.s, t1.s, t2.ts
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [ts, s1, s, ts1]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    CROSS t2
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Top K               |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |  2 |   └─Cross Join      |       |       1 |
                            |* 3 |     ├─Interval Scan | t1    |       1 |
                            |  4 |     └─Build         |       |       1 |
                            |  5 |       └─Table Scan  | t2    |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [ts, s1, s, ts1]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              3 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000 partiallySorted: true
                              keys: [ts, s1, s, ts1]
                                SelectedRecord
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithLtJoin() throws Exception {
        // Case when order by is for more than one table prefix
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                        FROM t1
                        LT JOIN t2 ON t1.s = t2.s
                        WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                        ORDER BY t1.s, t2.ts
                        LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts1]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    LT t2
                                      keys: [t2.s = t1.s]
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Top K                    |       |       1 |
                            |  1 | └─Projection             |       |       1 |
                            |* 2 |   └─Lt Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Interval Scan      | t1    |       1 |
                            |  4 |     └─Table Scan         | t2    |       1 |
                            ---------------------------------------------------
                            
                              0 - keys: [s, ts1]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              2 - condition: t1.s = t2.s
                              3 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000
                              keys: [s, ts1]
                                SelectedRecord
                                    Lt Join Light
                                      condition: t2.s=t1.s
                                      symbolKeyJoin: true
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t1
                                              intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\t\t
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\t\t
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\t\t
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithRegularJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));
            execute(orderByAdviceDdl.replace(" t ", " t2 "));
            execute(orderByAdviceDml.replace(" t ", " t1 "));
            execute(orderByAdviceDml.replace(" t ", " t2 "));

            final String query = """
                    SELECT t1.s, t1.ts, t2.s, t2.ts
                    FROM t1
                    JOIN t2 ON t1.s = t2.s
                    WHERE t1.ts BETWEEN '2023-09-01T00:00:00.000Z' AND '2023-09-01T01:00:00.000Z'
                    ORDER BY t1.s, t1.ts, t2.ts
                    LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Sort
                                keys: [s, ts, ts1]
                                Project
                                  columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                                  Join
                                    Master t1
                                      Filter
                                        predicate: between(t1.ts, '2023-09-01T00:00:00.000Z'::TIMESTAMP, '2023-09-01T01:00:00.000Z'::TIMESTAMP)
                                        Scan
                                          table: t1
                                          columns: [s, ts]
                                    INNER t2
                                      keys: [t2.s = t1.s]
                                      Scan
                                        table: t2
                                        columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Top K                 |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |* 2 |   └─Hash Join         |       |       1 |
                            |  3 |     ├─Table Scan      | t2    |       1 |
                            |  4 |     └─Hash Build      |       |       1 |
                            |* 5 |       └─Interval Scan | t1    |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [s, ts, ts1]
                                  limit: 1000000
                              1 - columns: [t1.s, t1.ts, t2.s AS s1, t2.ts AS ts1]
                              2 - condition: t1.s = t2.s
                              5 - intervals: ts in [2023-09-01, 2023-09-01T01:00:00.000001Z)
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1000000
                              keys: [s, ts, ts1]
                                SelectedRecord
                                    Hash Join Light
                                      condition: t2.s=t1.s
                                      symbolKeyJoin: true
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: t1
                                                  intervals: [("2023-09-01T00:00:00.000000Z","2023-09-01T01:00:00.000000Z")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tts\ts1\tts1
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:00:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:10:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:00:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:10:00.000000Z
                            a\t2023-09-01T00:20:00.000000Z\ta\t2023-09-01T00:20:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:05:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:15:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:05:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:15:00.000000Z
                            b\t2023-09-01T00:25:00.000000Z\tb\t2023-09-01T00:25:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T01:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T02:00:00.000000Z
                            c\t2023-09-01T01:00:00.000000Z\tc\t2023-09-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByAdviceWorksWithoutJoin1() throws Exception {
        // Case when no join
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));

            final String query = """
                    SELECT s, ts
                        FROM t1
                        ORDER BY t1.s, t1.ts
                        LIMIT 1000000;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: 1000000
                              Project
                                columns: [s, ts]
                                Sort
                                  keys: [s, ts]
                                  Scan
                                    table: t1
                                    columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | t1    |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s, ts]
                                  limit: 1000000
                            """)
                    .assertsPlan("""
                            Async Top K lo: 1000000 workers: 1
                              filter: null
                              keys: [s, ts]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t1
                            """);

            Misc.free(select(query, sqlExecutionContext));
        });
    }

    @Test
    public void testOrderByAdviceWorksWithoutJoin2() throws Exception {
        // Test with reverse limit, expect sort due to symbol first
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));

            final String query = """
                    SELECT s, ts
                        FROM t1
                        ORDER BY t1.s, t1.ts
                        LIMIT -10;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Limit
                              lo: -10
                              Project
                                columns: [s, ts]
                                Sort
                                  keys: [s, ts]
                                  Scan
                                    table: t1
                                    columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | t1    |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s, ts]
                                  limit: -10
                            """)
                    .assertsPlan("""
                            Encode sort light lo: -10
                              keys: [s, ts]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t1
                            """);

            Misc.free(select(query, sqlExecutionContext));
        });
    }

    @Test
    public void testOrderByAdviceWorksWithoutJoin3() throws Exception {
        // Test with reverse limit
        assertMemoryLeak(() -> {
            execute(orderByAdviceDdl.replace(" t ", " t1 "));

            final String query = """
                    SELECT s, ts
                        FROM t1
                        ORDER BY t1.ts, t1.s
                        LIMIT -10;""";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [s, ts]
                              Sort
                                keys: [ts, s]
                                Limit
                                  lo: 10
                                  Sort
                                    keys: [ts desc, s desc]
                                    Scan
                                      table: t1
                                      columns: [s, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Top K        |       |       1 |
                            |  2 |   └─Table Scan | t1    |       1 |
                            -----------------------------------------
                            
                              0 - keys: [ts, s]
                              1 - keys: [ts desc, s desc]
                                  limit: 10
                              2 - order: ts desc
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [ts, s]
                                Encode sort light lo: 10 partiallySorted: true
                                  keys: [ts desc, s desc]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t1
                            """);

            Misc.free(select(query, sqlExecutionContext));
        });
    }

    // issue 6256
    @Test
    public void testOrderByJoinCursorFuncNpe() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tango (ts TIMESTAMP);");
            execute("insert into tango values(100000)");
            execute("insert into tango values(100001)");
            assertQuery("SELECT ts + x  FROM tango CROSS JOIN (SELECT x FROM long_sequence(1)) ORDER BY x;")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            column
                            1970-01-01T00:00:00.100001Z
                            1970-01-01T00:00:00.100002Z
                            """);
        });
    }

    @Test
    public void testOrderByNotChooseByParent() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (f1 float, f2 float, ts timestamp) timestamp(ts)");
            execute("insert into tab VALUES(1, 10, '2024-12-24T00:11:00.000Z'), (2, 20, '2024-12-24T00:11:00.000Z')");
            String q1 = "select f2 - f1 as p1, f1, f2 from tab order by ts desc";
            assertQuery(q1)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - columns: [p1, f1, f2]
                              1 - columns: [f2 - f1 AS p1, f1, f2, ts]
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                VirtualRecord
                                  functions: [f2-f1,f1,f2,ts]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: tab
                            """);
            assertQuery(q1)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            p1\tf1\tf2
                            18.0\t2.0\t20.0
                            9.0\t1.0\t10.0
                            """);

            String q2 = "select f2 - f1, f1, f2 from tab order by ts desc";
            assertQuery(q2)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - columns: [column, f1, f2]
                              1 - columns: [f2 - f1 AS column, f1, f2, ts]
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                VirtualRecord
                                  functions: [f2-f1,f1,f2,ts]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: tab
                            """);
            assertQuery(q2)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            column\tf1\tf2
                            18.0\t2.0\t20.0
                            9.0\t1.0\t10.0
                            """);
        });
    }

    @Test
    public void testOrderingOfSortsInSingleTimestampCase() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table a ( i int, ts timestamp) timestamp(ts)");
            execute("insert into a select x::int as i, x::timestamp as ts from long_sequence(10000)");

            assertQuery("select * from " +
                    "(select * from " +
                    "   (select * from a) " +
                    "    cross join " +
                    "   (select * from a) " +
                    " order by ts desc " +
                    " limit 10" +
                    ") " +
                    "order by ts desc")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |  2 |   └─Cross Join     |       |       1 |
                            |  3 |     ├─Table Scan   | a     |       1 |
                            |  4 |     └─Build        |       |       1 |
                            |  5 |       └─Table Scan | a     |       1 |
                            ---------------------------------------------
                            
                              0 - limit: 10
                              1 - columns: [_xQdbA3.i, _xQdbA3.ts, _xQdbA4.i AS i1, _xQdbA4.ts AS ts1]
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .assertsPlan("""
                            Limit value: 10 skip-rows: 0 take-rows: 10
                                SelectedRecord
                                    Cross Join
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: a
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                            """);

            assertQuery("select * from " +
                    "(select * from " +
                    "   (select * from a) " +
                    "    cross join " +
                    "   (select * from a) " +
                    " order by ts desc " +
                    " limit 10" +
                    ") " +
                    "order by ts desc")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            i\tts\ti1\tts1
                            10000\t1970-01-01T00:00:00.010000Z\t1\t1970-01-01T00:00:00.000001Z
                            10000\t1970-01-01T00:00:00.010000Z\t2\t1970-01-01T00:00:00.000002Z
                            10000\t1970-01-01T00:00:00.010000Z\t3\t1970-01-01T00:00:00.000003Z
                            10000\t1970-01-01T00:00:00.010000Z\t4\t1970-01-01T00:00:00.000004Z
                            10000\t1970-01-01T00:00:00.010000Z\t5\t1970-01-01T00:00:00.000005Z
                            10000\t1970-01-01T00:00:00.010000Z\t6\t1970-01-01T00:00:00.000006Z
                            10000\t1970-01-01T00:00:00.010000Z\t7\t1970-01-01T00:00:00.000007Z
                            10000\t1970-01-01T00:00:00.010000Z\t8\t1970-01-01T00:00:00.000008Z
                            10000\t1970-01-01T00:00:00.010000Z\t9\t1970-01-01T00:00:00.000009Z
                            10000\t1970-01-01T00:00:00.010000Z\t10\t1970-01-01T00:00:00.000010Z
                            """);
        });
    }

    @Test
    public void testPushDownLimitFromChooseToNone() throws Exception {
        assertMemoryLeak(() -> {
            execute(tripsDdl);
            drainWalQueue();
            assertQuery("select cab_type, vendor_id, pickup_datetime from trips \n" +
                    "order by pickup_datetime desc, cab_type desc limit 100;")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | trips |       1 |
                            ---------------------------------------
                            
                              0 - keys: [pickup_datetime desc, cab_type desc]
                                  limit: 100
                              1 - order: pickup_datetime desc
                            
                            Note
                              - output ordered by pickup_datetime desc
                            """)
                    .assertsPlan("""
                            Encode sort light lo: 100 partiallySorted: true
                              keys: [pickup_datetime desc, cab_type desc]
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: trips
                            """);
        });
    }

    @Test
    public void testPushDownLimitFromChooseToNoneWithHiLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute(tripsDdl);
            drainWalQueue();
            assertQuery("select cab_type, vendor_id, pickup_datetime from trips \n" +
                    "order by pickup_datetime desc, cab_type desc limit 100, 110;")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | trips |       1 |
                            ---------------------------------------
                            
                              0 - keys: [pickup_datetime desc, cab_type desc]
                                  limit: 100, 110
                              1 - order: pickup_datetime desc
                            
                            Note
                              - output ordered by pickup_datetime desc
                            """)
                    .assertsPlan("""
                            Encode sort light lo: 100 hi: 110
                              keys: [pickup_datetime desc, cab_type desc]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trips
                            """);
        });
    }

    @Test
    public void testQueryPlanForFirstAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForFirstAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(x) from y";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(x) AS FIRST]
                                Scan
                                  table: y
                                  columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(x) AS FIRST]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [first(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForJoinAndUnionQueryWithJoinOnDesignatedTimestampColumnWithLastFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            execute("create table y1 ( x int, ts timestamp) timestamp(ts);");
            execute("create table y2 ( x int, ts timestamp) timestamp(ts);");
            final String query = """
                    select  * from y\s
                    left join\s
                    y1 on\s
                    y1.x = y.x
                    INNER join (select LAST(ts) from y2) as y2\s
                    on y2.LAST = y1.ts""";
            String queryNew = query + " union \n" + query;
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(queryNew)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Union
                              Project
                                columns: [y.x, y.ts, y1.x AS x1, y1.ts AS ts1, y2.LAST]
                                Join
                                  Master y
                                    Scan
                                      table: y
                                      columns: [x, ts]
                                  LEFT y1
                                    keys: [y1.x = y.x]
                                    Scan
                                      table: y1
                                      columns: [x, ts]
                                  INNER y2
                                    keys: [y2.LAST = y1.ts]
                                    Project
                                      columns: [LAST]
                                      Aggregate
                                        keys: []
                                        values: [last(ts) AS LAST]
                                        Limit
                                          lo: 1
                                          Sort
                                            keys: [ts desc]
                                            Scan
                                              table: y2
                                              columns: [ts]
                              Project
                                columns: [y.x, y.ts, y1.x AS x1, y1.ts AS ts1, y2.LAST]
                                Join
                                  Master y
                                    Scan
                                      table: y
                                      columns: [x, ts]
                                  LEFT y1
                                    keys: [y1.x = y.x]
                                    Scan
                                      table: y1
                                      columns: [x, ts]
                                  INNER y2
                                    keys: [y2.LAST = y1.ts]
                                    Project
                                      columns: [LAST]
                                      Aggregate
                                        keys: []
                                        values: [last(ts) AS LAST]
                                        Limit
                                          lo: 1
                                          Sort
                                            keys: [ts desc]
                                            Scan
                                              table: y2
                                              columns: [ts]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Projection           |       |       1 |
                            |* 1 | └─Hash Join          |       |       1 |
                            |* 2 |   ├─Hash Left Join   |       |       1 |
                            |  3 |   │ ├─Table Scan     | y     |       1 |
                            |  4 |   │ └─Hash Build     |       |       1 |
                            |  5 |   │   └─Table Scan   | y1    |       1 |
                            |  6 |   └─Hash Build       |       |       1 |
                            |  7 |     └─Group By       |       |       1 |
                            |  8 |       └─Top K        |       |       1 |
                            |  9 |         └─Table Scan | y2    |       1 |
                            -----------------------------------------------
                            
                              0 - columns: [y.x, y.ts, y1.x AS x1, y1.ts AS ts1, y2.LAST]
                              1 - condition: y1.ts = y2.LAST
                              2 - condition: y.x = y1.x
                              7 - values: [last(ts) AS LAST]
                              8 - keys: [ts desc]
                                  limit: 1
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: y2.LAST=y1.ts
                                    Hash Left Outer Join Light
                                      condition: y1.x=y.x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: y
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y1
                                    Hash
                                        Timestamp Endpoint
                                          value: last(ts)
                                            Async Top K lo: 1 workers: 1
                                              filter: null
                                              keys: [ts desc]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: y2
                            """
                    );
        });
    }

    @Test
    public void testQueryPlanForLastAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForLastAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(x) from y";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(x) AS LAST]
                                Scan
                                  table: y
                                  columns: [x]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(x) AS LAST]
                              1 - limit: -1
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [last(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForMaxAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select max(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [max]
                              Aggregate
                                keys: []
                                values: [max(ts) AS max]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts)]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForMaxAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(x) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(x) AS MAX]
                                Scan
                                  table: y
                                  columns: [x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - values: [max(x) AS MAX]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [max(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForMinAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select min(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [min]
                              Aggregate
                                keys: []
                                values: [min(ts) AS min]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts)]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForMinAggregateFunctionOnNonDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(x) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(x) AS MIN]
                                Scan
                                  table: y
                                  columns: [x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - values: [min(x) AS MIN]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [min(x)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForNestedFirstFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select FIRST(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForNestedLastFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select LAST(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForNestedMaxFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select MAX(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(ts) AS MAX]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS MAX]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForNestedMinFunctionOptimisationOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select MIN(ts) from y)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(ts) AS MIN]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS MIN]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForNestedUnionQueryOnForMinMaxFirstLastOnAggregateTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select * from (select FIRST(ts) from y union select LAST(ts) from y union select min(ts) from y  " +
                    "union select max(ts) from y)";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Union
                                Union
                                  Union
                                    Project
                                      columns: [FIRST]
                                      Aggregate
                                        keys: []
                                        values: [first(ts) AS FIRST]
                                        Limit
                                          lo: 1
                                          Scan
                                            table: y
                                            columns: [ts]
                                    Project
                                      columns: [LAST]
                                      Aggregate
                                        keys: []
                                        values: [last(ts) AS LAST]
                                        Limit
                                          lo: 1
                                          Sort
                                            keys: [ts desc]
                                            Scan
                                              table: y
                                              columns: [ts]
                                  Project
                                    columns: [min]
                                    Aggregate
                                      keys: []
                                      values: [min(ts) AS min]
                                      Limit
                                        lo: 1
                                        Scan
                                          table: y
                                          columns: [ts]
                                Project
                                  columns: [max]
                                  Aggregate
                                    keys: []
                                    values: [max(ts) AS max]
                                    Limit
                                      lo: 1
                                      Sort
                                        keys: [ts desc]
                                        Scan
                                          table: y
                                          columns: [ts]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            |  Id | Operation              | Table | Workers |
                            --------------------------------------------------
                            |   0 | Group By               |       |       1 |
                            |   1 | └─Union All            |       |       1 |
                            |   2 |   ├─Union All          |       |       1 |
                            |   3 |   │ ├─Union All        |       |       1 |
                            |   4 |   │ │ ├─Group By       |       |       1 |
                            |   5 |   │ │ │ └─Limit        |       |       1 |
                            |   6 |   │ │ │   └─Table Scan | y     |       1 |
                            |   7 |   │ │ └─Group By       |       |       1 |
                            |   8 |   │ │   └─Limit        |       |       1 |
                            |   9 |   │ │     └─Table Scan | y     |       1 |
                            |  10 |   │ └─Group By         |       |       1 |
                            |  11 |   │   └─Limit          |       |       1 |
                            |  12 |   │     └─Table Scan   | y     |       1 |
                            |  13 |   └─Group By           |       |       1 |
                            |  14 |     └─Limit            |       |       1 |
                            |  15 |       └─Table Scan     | y     |       1 |
                            --------------------------------------------------
                            
                               0 - keys: [FIRST]
                                   values: []
                               4 - values: [first(ts) AS FIRST]
                               5 - limit: 1
                               7 - values: [last(ts) AS LAST]
                               8 - limit: 1
                               9 - order: ts desc
                              10 - values: [min(ts)]
                              11 - limit: 1
                              13 - values: [max(ts)]
                              14 - limit: 1
                              15 - order: ts desc
                            """)
                    .assertsPlan("""
                            Union
                                Union
                                    Union
                                        Timestamp Endpoint
                                          value: first(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: y
                                        Timestamp Endpoint
                                          value: last(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: y
                                    Timestamp Endpoint
                                      value: min(ts)
                                        Limit value: 1 skip-rows: 0 take-rows: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                Timestamp Endpoint
                                  value: max(ts)
                                    Limit value: 1 skip-rows: 0 take-rows: 0
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForSelectingMultipleColumnsIncludingFirstFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, FIRST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, FIRST]
                              Aggregate
                                keys: [x]
                                values: [first(ts) AS FIRST]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [first(ts) AS FIRST]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [x]
                              values: [first(ts)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForSelectingMultipleColumnsIncludingLastFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, LAST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, LAST]
                              Aggregate
                                keys: [x]
                                values: [last(ts) AS LAST]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [last(ts) AS LAST]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [x]
                              values: [last(ts)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForSelectingMultipleColumnsIncludingMaxFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, MAX(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, MAX]
                              Aggregate
                                keys: [x]
                                values: [max(ts) AS MAX]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [max(ts) AS MAX]
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: true workers: 1
                              keys: [x]
                              values: [max_designated(ts)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForSelectingMultipleColumnsIncludingMinFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, MIN(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, MIN]
                              Aggregate
                                keys: [x]
                                values: [min(ts) AS MIN]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [min(ts) AS MIN]
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: true workers: 1
                              keys: [x]
                              values: [min_designated(ts)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

        });
    }

    @Test
    public void testQueryPlanForUnionQueryOnForMinMaxFirstLastOnAggregateTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from y union select LAST(ts) from y union select min(ts) from y  union select max(ts) from y";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Union
                              Union
                                Union
                                  Project
                                    columns: [FIRST]
                                    Aggregate
                                      keys: []
                                      values: [first(ts) AS FIRST]
                                      Limit
                                        lo: 1
                                        Scan
                                          table: y
                                          columns: [ts]
                                  Project
                                    columns: [LAST]
                                    Aggregate
                                      keys: []
                                      values: [last(ts) AS LAST]
                                      Limit
                                        lo: 1
                                        Sort
                                          keys: [ts desc]
                                          Scan
                                            table: y
                                            columns: [ts]
                                Project
                                  columns: [min]
                                  Aggregate
                                    keys: []
                                    values: [min(ts) AS min]
                                    Limit
                                      lo: 1
                                      Scan
                                        table: y
                                        columns: [ts]
                              Project
                                columns: [max]
                                Aggregate
                                  keys: []
                                  values: [max(ts) AS max]
                                  Limit
                                    lo: 1
                                    Sort
                                      keys: [ts desc]
                                      Scan
                                        table: y
                                        columns: [ts]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            |  Id | Operation              | Table | Workers |
                            --------------------------------------------------
                            |   0 | Group By               |       |       1 |
                            |   1 | └─Union All            |       |       1 |
                            |   2 |   ├─Union All          |       |       1 |
                            |   3 |   │ ├─Union All        |       |       1 |
                            |   4 |   │ │ ├─Group By       |       |       1 |
                            |   5 |   │ │ │ └─Limit        |       |       1 |
                            |   6 |   │ │ │   └─Table Scan | y     |       1 |
                            |   7 |   │ │ └─Group By       |       |       1 |
                            |   8 |   │ │   └─Limit        |       |       1 |
                            |   9 |   │ │     └─Table Scan | y     |       1 |
                            |  10 |   │ └─Group By         |       |       1 |
                            |  11 |   │   └─Limit          |       |       1 |
                            |  12 |   │     └─Table Scan   | y     |       1 |
                            |  13 |   └─Group By           |       |       1 |
                            |  14 |     └─Limit            |       |       1 |
                            |  15 |       └─Table Scan     | y     |       1 |
                            --------------------------------------------------
                            
                               0 - keys: [FIRST]
                                   values: []
                               4 - values: [first(ts) AS FIRST]
                               5 - limit: 1
                               7 - values: [last(ts) AS LAST]
                               8 - limit: 1
                               9 - order: ts desc
                              10 - values: [min(ts)]
                              11 - limit: 1
                              13 - values: [max(ts)]
                              14 - limit: 1
                              15 - order: ts desc
                            """)
                    .assertsPlan("""
                            Union
                                Union
                                    Union
                                        Timestamp Endpoint
                                          value: first(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: y
                                        Timestamp Endpoint
                                          value: last(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: y
                                    Timestamp Endpoint
                                      value: min(ts)
                                        Limit value: 1 skip-rows: 0 take-rows: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                Timestamp Endpoint
                                  value: max(ts)
                                    Limit value: 1 skip-rows: 0 take-rows: 0
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: y
                            """
                    );
        });
    }

    @Test
    public void testQueryPlanForWhereClauseOnNestedModelWithFirstAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForWhereClauseOnNestedModelWithLastAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForWhereClauseOnNestedModelWithMaxAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(ts) AS MAX]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS MAX]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForWhereClauseOnNestedModelWithMinAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(ts) AS MIN]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS MIN]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForWhereClauseWithFirstAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForWhereClauseWithLastAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForWhereClauseWithMaxAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(ts) AS MAX]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS MAX]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanForWhereClauseWithMinAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(ts) AS MIN]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS MIN]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanWithAliasForFirstAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [first(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS ts1]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanWithAliasForLastAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [last(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS ts1]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanWithAliasForMaxAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [max(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Scan
                                      table: y
                                      columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS ts1]
                              1 - limit: 1
                              2 - order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testQueryPlanWithAliasForMinAggregateFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(ts) as ts1 from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts1]
                              Aggregate
                                keys: []
                                values: [min(ts) AS ts1]
                                Limit
                                  lo: 1
                                  Scan
                                    table: y
                                    columns: [ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS ts1]
                              1 - limit: 1
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Limit value: 1 skip-rows: 0 take-rows: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testRangeFillWhenThereAreNoRecords() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE 'trades' (
                      symbol SYMBOL capacity 256 CACHE,
                      side SYMBOL capacity 256 CACHE,
                      price DOUBLE,
                      amount DOUBLE,
                      timestamp TIMESTAMP
                    ) timestamp (timestamp) PARTITION BY DAY WAL;""");
            drainWalQueue();

            String query = """
                    with a as (
                    SELECT\s
                        timestamp,
                        vwap(price, amount) AS vwap_price,
                        sum(amount) AS volume
                    FROM trades
                    WHERE symbol = 'MEH' AND timestamp > dateadd('d', -1, now())
                    SAMPLE by 1h FILL(NULL)
                    )
                    select * from a;""";

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("timestamp")
                    .returns("timestamp\tvwap_price\tvolume\n");
        });
    }

    @Test
    public void testRewriteNegativeLimitAndHiLimitAvoidsJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("""
                    SELECT trades.timestamp, * FROM trades
                    ASOF JOIN (SELECT * from trades) trades2
                     LIMIT -3, -10;""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation                  | Table  | Workers |
                            ------------------------------------------------------
                            |  0 | Limit                      |        |       1 |
                            |  1 | └─Projection               |        |       1 |
                            |  2 |   └─Asof Join Frame Lookup |        |       1 |
                            |  3 |     ├─Table Scan           | trades |       1 |
                            |  4 |     └─Table Scan           | trades |       1 |
                            ------------------------------------------------------
                            
                              0 - limit: -3, -10
                              1 - columns: [trades.timestamp, trades.symbol, trades.side, trades.price, trades.amount, trades.timestamp AS timestamp1, trades2.symbol AS symbol1, trades2.side AS side1, trades2.price AS price1, trades2.amount AS amount1, trades2.timestamp AS timestamp2]
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit left: -3 right: -10 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    AsOf Join Fast
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitAvoidsJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("""
                    SELECT trades.timestamp, * FROM trades
                    ASOF JOIN (SELECT * from trades) trades2
                     LIMIT -3;""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation                  | Table  | Workers |
                            ------------------------------------------------------
                            |  0 | Limit                      |        |       1 |
                            |  1 | └─Projection               |        |       1 |
                            |  2 |   └─Asof Join Frame Lookup |        |       1 |
                            |  3 |     ├─Table Scan           | trades |       1 |
                            |  4 |     └─Table Scan           | trades |       1 |
                            ------------------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [trades.timestamp, trades.symbol, trades.side, trades.price, trades.amount, trades.timestamp AS timestamp1, trades2.symbol AS symbol1, trades2.side AS side1, trades2.price AS price1, trades2.amount AS amount1, trades2.timestamp AS timestamp2]
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit value: -3 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    AsOf Join Fast
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitHandleTimestampAndAliases() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("select timestamp ts1, timestamp ts2 from trades limit -3")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Limit          |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [timestamp AS ts1, timestamp AS ts2]
                            
                            Note
                              - output ordered by ts1
                            """)
                    .assertsPlan("""
                            Limit value: -3 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """
                    );
        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesExistingOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            execute("insert into trades (timestamp, side, symbol) values " +
                    "(0, 'sell', 'abc'), (0, 'buy', 'abc'), (0, 'buy', 'def'), (0, 'buy', 'fgh'), (1, 'sell', 'abc')");
            drainWalQueue();
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side DESC; ")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tsell
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000001Z\tsell
                            """);
            // last 3 rows of the result set above
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side DESC LIMIT -3;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Sort           |        |       1 |
                            |  1 | └─Top K        |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp, side desc]
                              1 - keys: [timestamp desc, side]
                                  limit: 3
                              2 - order: timestamp desc
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [timestamp, side desc]
                                Encode sort light lo: 3 partiallySorted: true
                                  keys: [timestamp desc, side]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: trades
                            """)
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000001Z\tsell
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesExistingOrderByAscAsc() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            execute("insert into trades (timestamp, side, symbol) values " +
                    "(0, 'sell', 'abc'), (0, 'buy', 'abc'), (0, 'buy', 'def'), (0, 'buy', 'fgh'), (1, 'sell', 'abc')");
            drainWalQueue();
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side ASC; ")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tsell
                            1970-01-01T00:00:00.000001Z\tsell
                            """);
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side ASC LIMIT -3;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Sort           |        |       1 |
                            |  1 | └─Top K        |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp, side]
                              1 - keys: [timestamp desc, side desc]
                                  limit: 3
                              2 - order: timestamp desc
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [timestamp, side]
                                Encode sort light lo: 3 partiallySorted: true
                                  keys: [timestamp desc, side desc]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: trades
                            """)
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tsell
                            1970-01-01T00:00:00.000001Z\tsell
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesExistingOrderByCaseCheck() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("SELECT timestamp, side FROM tRaDEs ORDER BY tiMesTAmP ASC, sIDe DESC LIMIT -3;")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Sort           |        |       1 |
                            |  1 | └─Top K        |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp, side desc]
                              1 - keys: [timestamp desc, side]
                                  limit: 3
                              2 - order: timestamp desc
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [timestamp, side desc]
                                Encode sort light lo: 3 partiallySorted: true
                                  keys: [timestamp desc, side]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: trades
                            """);
            execute("insert into trades (timestamp, side, symbol) values " +
                    "(0, 'sell', 'abc'), (0, 'buy', 'abc'), (0, 'buy', 'def'), (0, 'buy', 'fgh'), (1, 'sell', 'abc')");
            drainWalQueue();
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side DESC; ")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tsell
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000001Z\tsell
                            """);
            // last 3 roes of the result set above
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side DESC LIMIT -3;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000001Z\tsell
                            """);

        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesExistingOrderByThreeTerms() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            execute(
                    "insert into trades (timestamp, side, symbol) values " +
                            "(0, 'sell', 'abc'), (0, 'buy', 'abc'), (0, 'buy', 'def'), (0, 'buy', 'fgh'), (1, 'sell', 'abc')"
            );
            drainWalQueue();
            assertQuery("SELECT timestamp, side, symbol FROM trades ORDER BY timestamp ASC, side DESC, symbol ASC;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tside\tsymbol
                            1970-01-01T00:00:00.000000Z\tsell\tabc
                            1970-01-01T00:00:00.000000Z\tbuy\tabc
                            1970-01-01T00:00:00.000000Z\tbuy\tdef
                            1970-01-01T00:00:00.000000Z\tbuy\tfgh
                            1970-01-01T00:00:00.000001Z\tsell\tabc
                            """);
            assertQuery("SELECT timestamp, side, symbol FROM trades ORDER BY timestamp ASC, side DESC, symbol ASC LIMIT -3;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Sort           |        |       1 |
                            |  1 | └─Top K        |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp, side desc, symbol]
                              1 - keys: [timestamp desc, side, symbol desc]
                                  limit: 3
                              2 - order: timestamp desc
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [timestamp, side desc, symbol]
                                Encode sort light lo: 3 partiallySorted: true
                                  keys: [timestamp desc, side, symbol desc]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: trades
                            """)
                    .returns("""
                            timestamp\tside\tsymbol
                            1970-01-01T00:00:00.000000Z\tbuy\tdef
                            1970-01-01T00:00:00.000000Z\tbuy\tfgh
                            1970-01-01T00:00:00.000001Z\tsell\tabc
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesExistingOrderByWithHiLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side DESC LIMIT -1, -3;")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Sort           |        |       1 |
                            |  1 | └─Top K        |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp, side desc]
                              1 - keys: [timestamp desc, side]
                                  limit: 3, 1
                              2 - order: timestamp desc
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Encode sort light lo: -1 hi: -3 partiallySorted: true
                              keys: [timestamp, side desc]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                            """);
            execute("insert into trades (timestamp, side, symbol) values " +
                    "(0, 'sell1', 'abc'), (0, 'buy', 'abc'), (0, 'buy', 'def'), (0, 'buy', 'fgh'), (1, 'sell', 'abc')");
            drainWalQueue();
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side DESC;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tsell1
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000001Z\tsell
                            """);
            assertQuery("SELECT timestamp, side FROM trades ORDER BY timestamp ASC, side DESC LIMIT -3;")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tside
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000000Z\tbuy
                            1970-01-01T00:00:00.000001Z\tsell
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesWildcards() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("select timestamp, * from trades limit -3")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Limit          |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [timestamp, symbol, side, price, amount, timestamp AS timestamp1]
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit value: -3 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesWildcardsManualAliasing() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("select *, timestamp ts1, timestamp ts2 from trades limit -3")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Limit          |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [symbol, side, price, amount, timestamp, timestamp AS ts1, timestamp AS ts2]
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit value: -3 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitHandlesWildcardsTimestampNotFirst() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("select *, timestamp from trades limit -3")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Limit          |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [symbol, side, price, amount, timestamp, timestamp AS timestamp1]
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit value: -3 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitWithHiLimitHandleTimestampAndAliases() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("select timestamp ts1, timestamp ts2 from trades limit -3, -10")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Limit          |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - limit: -3, -10
                              1 - columns: [timestamp AS ts1, timestamp AS ts2]
                            
                            Note
                              - output ordered by ts1
                            """)
                    .assertsPlan("""
                            Limit left: -3 right: -10 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitWithHiLimitHandlesWildcardsManualAliasing() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("select *, timestamp ts1, timestamp ts2 from trades limit -3, -10;")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Limit          |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - limit: -3, -10
                              1 - columns: [symbol, side, price, amount, timestamp, timestamp AS ts1, timestamp AS ts2]
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit left: -3 right: -10 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteNegativeLimitWithHiLimitHandlesWildcardsTimestampNotFirst() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            drainWalQueue();
            assertQuery("select *, timestamp from trades limit -3, -10;")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Limit          |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |  2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - limit: -3, -10
                              1 - columns: [symbol, side, price, amount, timestamp, timestamp AS timestamp1]
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit left: -3 right: -10 skip-rows: 0 take-rows: 0
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testRewriteTrivialExpressions() throws Exception {
        testRewriteTrivialExpressions(false);
    }

    @Test
    public void testRewriteTrivialExpressions2() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (
                                id0 long,
                                id1 long,
                                ts timestamp
                            ) TIMESTAMP(ts) PARTITION BY DAY;"""
            );
            execute("INSERT INTO x VALUES(1, 1, '2021-01-01T12:34:00');");
            execute("INSERT INTO x VALUES(2, 2, '2021-01-01T12:35:00');");

            final String query = "SELECT id0, id1, 2 - id0 + 1 id0_1, 2 / (id1 * 2) id1_1, count(*) AS c " +
                    "FROM x " +
                    "GROUP BY id0, id1, id0 / 42, 1 / (id1 * 42) " +
                    "ORDER BY c DESC, id0 DESC";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |  3 |     └─Table Scan | x     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [c desc, id0 desc]
                              1 - columns: [id0, id1, 2 - id0 + 1 AS id0_1, 2 / (id1 * 2) AS id1_1, c]
                              2 - keys: [id0, id1, id0 / 42 AS column, 1 / (id1 * 42) AS column1]
                                  values: [count() AS c]
                            """)
                    .assertsPlan("""
                            Encode sort light
                              keys: [c desc, id0 desc]
                                VirtualRecord
                                  functions: [id0,id1,2-id0+1,2/id1*2,c]
                                    Async Group By workers: 1
                                      keys: [id0,id1,column,column1]
                                      keyFunctions: [id0/42,1/id1*42]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                            """);

            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id0\tid1\tid0_1\tid1_1\tc
                            2\t2\t1\t0\t1
                            1\t1\t2\t1\t1
                            """);
        });
    }

    @Test
    public void testRewriteTrivialExpressionsInOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (
                                id long,
                                ts timestamp
                            ) TIMESTAMP(ts) PARTITION BY DAY;"""
            );
            execute("INSERT INTO x VALUES(1, '2021-01-01T12:34:00');");
            execute("INSERT INTO x VALUES(2, '2021-01-01T12:35:00');");

            final String query = "WITH x1 AS ( " +
                    "  SELECT id id0, id / 2 id1, count(*) AS c " +
                    "  FROM x " +
                    "  GROUP BY id, id / 2 " +
                    "  ORDER BY c DESC" +
                    ") " +
                    "SELECT * " +
                    "FROM x x0 " +
                    "JOIN x1 ON x0.id = x1.id0;";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation              | Table | Workers |
                            -------------------------------------------------
                            |  0 | Projection             |       |       1 |
                            |* 1 | └─Hash Join            |       |       1 |
                            |  2 |   ├─Table Scan         | x     |       1 |
                            |  3 |   └─Hash Build         |       |       1 |
                            |  4 |     └─Sort             |       |       1 |
                            |  5 |       └─Projection     |       |       1 |
                            |  6 |         └─Group By     |       |       1 |
                            |  7 |           └─Table Scan | x     |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [x0.id, x0.ts, x1.id0, x1.id1, x1.c]
                              1 - condition: x0.id = x1.id0
                              4 - keys: [x1.c desc]
                              5 - columns: [id AS id0, id / 2 AS id1, c]
                              6 - keys: [id]
                                  values: [count() AS c]
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: x1.id0=x0.id
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                                    Hash
                                        Encode sort light
                                          keys: [c desc]
                                            VirtualRecord
                                              functions: [id,id/2,c]
                                                Async Group By workers: 1
                                                  keys: [id]
                                                  values: [count(*)]
                                                  filter: null
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: x
                            """);

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tts\tid0\tid1\tc
                            1\t2021-01-01T12:34:00.000000Z\t1\t0\t1
                            2\t2021-01-01T12:35:00.000000Z\t2\t1\t1
                            """);
        });
    }

    @Test
    public void testRewriteTrivialExpressionsInOuterJoin2() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (
                                id long,
                                ts timestamp
                            ) TIMESTAMP(ts) PARTITION BY DAY;"""
            );
            execute("INSERT INTO x VALUES(1, '2021-01-01T12:34:00');");
            execute("INSERT INTO x VALUES(2, '2021-01-01T12:35:00');");

            final String query = "WITH x1 AS ( " +
                    "  SELECT id id0, id / 2 id1, id / 2 + 1 id2, count(*) AS c " +
                    "  FROM x " +
                    "  GROUP BY id, id / 2, id / 2 + 1 " +
                    "  ORDER BY c DESC" +
                    ") " +
                    "SELECT * " +
                    "FROM x x0 " +
                    "JOIN x1 ON x0.id = x1.id0;";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Projection               |       |       1 |
                            |* 1 | └─Hash Join              |       |       1 |
                            |  2 |   ├─Table Scan           | x     |       1 |
                            |  3 |   └─Hash Build           |       |       1 |
                            |  4 |     └─Sort               |       |       1 |
                            |  5 |       └─Projection       |       |       1 |
                            |  6 |         └─Projection     |       |       1 |
                            |  7 |           └─Group By     |       |       1 |
                            |  8 |             └─Table Scan | x     |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [x0.id, x0.ts, x1.id0, x1.id1, x1.id2, x1.c]
                              1 - condition: x0.id = x1.id0
                              4 - keys: [x1.c desc]
                              5 - columns: [id AS id0, cse AS id1, cse + 1 AS id2, c]
                              6 - columns: [id, c, id / 2 AS cse]
                              7 - keys: [id]
                                  values: [count() AS c]
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: x1.id0=x0.id
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                                    Hash
                                        Encode sort light
                                          keys: [c desc]
                                            VirtualRecord
                                              functions: [id,id/2,id/2+1,c]
                                                Async Group By workers: 1
                                                  keys: [id]
                                                  values: [count(*)]
                                                  filter: null
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: x
                            """);

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tts\tid0\tid1\tid2\tc
                            1\t2021-01-01T12:34:00.000000Z\t1\t0\t1\t1
                            2\t2021-01-01T12:35:00.000000Z\t2\t1\t2\t1
                            """);
        });
    }

    @Test
    public void testRewriteTrivialExpressionsInOuterUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE x (
                                id long,
                                ts timestamp
                            ) TIMESTAMP(ts) PARTITION BY DAY;"""
            );
            execute("INSERT INTO x VALUES(1, '2021-01-01T12:34:00');");
            execute("INSERT INTO x VALUES(2, '2021-01-01T12:35:00');");

            final String query = "SELECT 1 id0, 2 id1, 1 c FROM long_sequence(1) " +
                    "UNION ALL " +
                    "(SELECT id id0, id * 2 id1, count(*) AS c " +
                    "FROM x " +
                    "GROUP BY id, id * 2 " +
                    "ORDER BY c DESC, id0);";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |  0 | Union All           |               |       1 |
                            |  1 | ├─Projection        |               |       1 |
                            |  2 | │ └─Projection      |               |       1 |
                            |  3 | │   └─Function Scan | long_sequence |       1 |
                            |  4 | └─Sort              |               |       1 |
                            |  5 |   └─Projection      |               |       1 |
                            |  6 |     └─Group By      |               |       1 |
                            |  7 |       └─Table Scan  | x             |       1 |
                            ------------------------------------------------------
                            
                              1 - columns: [id0::LONG, id1::LONG, c::LONG]
                              2 - columns: [1 AS id0, 2 AS id1, 1 AS c]
                              3 - count: 1
                              4 - keys: [c desc, id0]
                              5 - columns: [id AS id0, id * 2 AS id1, c]
                              6 - keys: [id]
                                  values: [count() AS c]
                            """)
                    .assertsPlan("""
                            Union All
                                VirtualRecord
                                  functions: [1,2,1]
                                    long_sequence count: 1
                                Encode sort light
                                  keys: [c desc, id0]
                                    VirtualRecord
                                      functions: [id,id*2,c]
                                        Async Group By workers: 1
                                          keys: [id]
                                          values: [count(*)]
                                          filter: null
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                            """);

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id0	id1	c
                            1	2	1
                            1	2	1
                            2	4	1
                            """);
        });
    }

    @Test
    public void testRewriteTrivialExpressions_aliasExpressionsEnabled() throws Exception {
        testRewriteTrivialExpressions(true);
    }

    @Test
    public void testSampleByExpressionDependOtherColumn() throws Exception {
        execute("""
                create table t (
                  timestamp TIMESTAMP,
                  symbol SYMBOL capacity 256 CACHE,
                  side SYMBOL CAPACITY 256 CACHE,
                  price double
                ) timestamp(timestamp) partition by day;""");

        execute("INSERT INTO t (timestamp, symbol, side, price) VALUES" +
                " ('2023-09-01T00:00:00.000Z', 'ETH-USD', 'buyer', 3240.0)," +
                " ('2023-09-01T01:00:00.000Z', 'ETH-USD', 'buyer', 3241.0)," +
                " ('2023-09-01T02:00:00.000Z', 'ETH-USD', 'buyer', 3242.0)," +
                " ('2023-09-01T03:00:00.000Z', 'ETH-USD', 'buyer', 3243.0)," +
                " ('2023-09-01T04:00:00.000Z', 'ETH-USD', 'buyer', 3244.0)," +
                " ('2023-09-01T05:00:00.000Z', 'ETH-USD', 'seller', 5.0)");
        assertMemoryLeak(() -> {
            final String query = "select timestamp, symbol, side, CASE WHEN price > 3240  THEN avg(price) END as price_today, CASE WHEN price < 3240  THEN avg(price) END as price_yesterday " +
                    "from t where timestamp >= '2023-09-01T00:00:00.000Z' and symbol = 'ETH-USD' sample by 1h";

            final String result = """
                    timestamp\tsymbol\tside\tprice_today\tprice_yesterday
                    2023-09-01T00:00:00.000000Z\tETH-USD\tbuyer\tnull\tnull
                    2023-09-01T01:00:00.000000Z\tETH-USD\tbuyer\t3241.0\tnull
                    2023-09-01T02:00:00.000000Z\tETH-USD\tbuyer\t3242.0\tnull
                    2023-09-01T03:00:00.000000Z\tETH-USD\tbuyer\t3243.0\tnull
                    2023-09-01T04:00:00.000000Z\tETH-USD\tbuyer\t3244.0\tnull
                    2023-09-01T05:00:00.000000Z\tETH-USD\tseller\tnull\t5.0
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("timestamp")
                    .returns(result);
        });

        assertMemoryLeak(() -> {
            final String query = "select timestamp, symbol, side, CASE WHEN extract('day', timestamp) =14  THEN avg(price) END as price_today, CASE WHEN true  THEN avg(price) END as price_yesterday " +
                    "from t where timestamp >= '2023-09-01T00:00:00.000Z' and symbol = 'ETH-USD' sample by 1h";

            final String result = """
                    timestamp\tsymbol\tside\tprice_today\tprice_yesterday
                    2023-09-01T00:00:00.000000Z\tETH-USD\tbuyer\tnull\t3240.0
                    2023-09-01T01:00:00.000000Z\tETH-USD\tbuyer\tnull\t3241.0
                    2023-09-01T02:00:00.000000Z\tETH-USD\tbuyer\tnull\t3242.0
                    2023-09-01T03:00:00.000000Z\tETH-USD\tbuyer\tnull\t3243.0
                    2023-09-01T04:00:00.000000Z\tETH-USD\tbuyer\tnull\t3244.0
                    2023-09-01T05:00:00.000000Z\tETH-USD\tseller\tnull\t5.0
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("timestamp")
                    .returns(result);
        });
    }

    @Test
    public void testSampleByFromToBasicWhereOptimisationBetween() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);

            final String query = "select ts, avg(x) from fromto\n" +
                    "sample by 5d from '2017-12-20' to '2018-01-31' align to calendar with offset '10:00'";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(ts >= '2017-12-20'::TIMESTAMP, ts < '2018-01-31'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);

            final String target = """
                    select ts, avg(x) from fromto
                    where ts >= '2017-12-20' and ts < '2018-01-31'
                    sample by 5d from '2017-12-20' to '2018-01-31' align to calendar with offset '10:00'""";

            assertQuery(target)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(ts >= '2017-12-20'::TIMESTAMP, ts < '2018-01-31'::TIMESTAMP, ts >= '2017-12-20'::TIMESTAMP, ts < '2018-01-31'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);
        });
    }

    @Test
    public void testSampleByFromToBasicWhereOptimisationGreaterThanOrEqualTo() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = "select ts, avg(x) from fromto\n" +
                    "sample by 5d from '2017-12-20' align to calendar with offset '10:00'";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: ts >= '2017-12-20'::TIMESTAMP
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);

            final String target = """
                    select ts, avg(x) from fromto
                    where ts >= '2017-12-20'
                    sample by 5d from '2017-12-20' align to calendar with offset '10:00'""";

            assertQuery(target)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(ts >= '2017-12-20'::TIMESTAMP, ts >= '2017-12-20'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);
        });
    }

    @Test
    public void testSampleByFromToBasicWhereOptimisationLesserThan() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = "select ts, avg(x) from fromto\n" +
                    "sample by 5d to '2018-01-31' align to calendar with offset '10:00'";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, null, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: ts < '2018-01-31'::TIMESTAMP
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);

            final String target = """
                    select ts, avg(x) from fromto
                    where ts < '2018-01-31'
                    sample by 5d to '2018-01-31' align to calendar with offset '10:00'""";

            assertQuery(target)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, null, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(ts < '2018-01-31'::TIMESTAMP, ts < '2018-01-31'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);
        });
    }

    @Test
    public void testSampleByFromToBasicWhereOptimisationNarrowing() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String fromNarrow = """
                    select ts, avg(x) from fromto
                    where ts >= '2017-12-20'
                    sample by 5d from '2017-12-22' align to calendar with offset '10:00'""";

            assertQuery(fromNarrow)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-22'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(ts >= '2017-12-20'::TIMESTAMP, ts >= '2017-12-22'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);

            final String toNarrow = """
                    select ts, avg(x) from fromto
                    where ts >= '2017-12-20'
                    sample by 5d TO '2017-12-22' align to calendar with offset '10:00'""";

            assertQuery(toNarrow)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, null, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(ts >= '2017-12-20'::TIMESTAMP, ts < '2017-12-22'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x]
                            """);
        });
    }

    @Test
    public void testSampleByFromToBasicWhereOptimisationWithExistingWhereBetween() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = """
                    select ts, avg(x) from fromto
                    where s != '5'
                    sample by 5d from '2017-12-20' to '2018-01-31' align to calendar with offset '10:00'
                    """;


            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(s != '5', ts >= '2017-12-20'::TIMESTAMP, ts < '2018-01-31'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x, s]
                            """);
        });
    }

    @Test
    public void testSampleByFromToBasicWhereOptimisationWithExistingWhereGreaterThanOrEqualTo() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = """
                    select ts, avg(x) from fromto
                    where s != '5'
                    sample by 5d from '2017-12-20' align to calendar with offset '10:00'
                    """;


            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(s != '5', ts >= '2017-12-20'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x, s]
                            """);
        });
    }

    @Test
    public void testSampleByFromToBasicWhereOptimisationWithExistingWhereLesserThan() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = """
                    select ts, avg(x) from fromto
                    where s != '5'
                    sample by 5d to '2018-01-31' align to calendar with offset '10:00'
                    """;


            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, null, '10:00', null) AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: and(s != '5', ts < '2018-01-31'::TIMESTAMP)
                                    Scan
                                      table: fromto
                                      columns: [ts, x, s]
                            """);
        });
    }

    @Test
    public void testSampleByFromToCheckingColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query =
                    "select ts, avg(x), " +
                            "string_agg(s, ',')," +
                            "avg(b)," +
                            "avg(e)," +
                            "avg(i)," +
                            "avg(f)," +
                            "avg(d)," +
                            "string_agg(str, ',')," +
                            "avg(k::double)," +
                            "avg(t::double)," +
                            "avg(n::double)," +
                            "from fromto sample by 5d from '2018-01-01' to '2018-01-31' fill(null)";

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg\tstring_agg\tavg1\tavg2\tavg3\tavg4\tavg5\tstring_agg1\tavg6\tavg7\tavg8
                            2018-01-01T00:00:00.000000Z\t120.5\t1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,83,84,85,86,87,88,89,90,91,92,93,94,95,96,97,98,99,100,101,102,103,104,105,106,107,108,109,110,111,112,113,114,115,116,117,118,119,120,121,122,123,124,125,126,127,128,129,130,131,132,133,134,135,136,137,138,139,140,141,142,143,144,145,146,147,148,149,150,151,152,153,154,155,156,157,158,159,160,161,162,163,164,165,166,167,168,169,170,171,172,173,174,175,176,177,178,179,180,181,182,183,184,185,186,187,188,189,190,191,192,193,194,195,196,197,198,199,200,201,202,203,204,205,206,207,208,209,210,211,212,213,214,215,216,217,218,219,220,221,222,223,224,225,226,227,228,229,230,231,232,233,234,235,236,237,238,239,240\t-0.03333333333333333\t120.5\t120.5\t120.5\t120.5\t1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,83,84,85,86,87,88,89,90,91,92,93,94,95,96,97,98,99,100,101,102,103,104,105,106,107,108,109,110,111,112,113,114,115,116,117,118,119,120,121,122,123,124,125,126,127,128,129,130,131,132,133,134,135,136,137,138,139,140,141,142,143,144,145,146,147,148,149,150,151,152,153,154,155,156,157,158,159,160,161,162,163,164,165,166,167,168,169,170,171,172,173,174,175,176,177,178,179,180,181,182,183,184,185,186,187,188,189,190,191,192,193,194,195,196,197,198,199,200,201,202,203,204,205,206,207,208,209,210,211,212,213,214,215,216,217,218,219,220,221,222,223,224,225,226,227,228,229,230,231,232,233,234,235,236,237,238,239,240\t120.5\t1.0\t120.5
                            2018-01-06T00:00:00.000000Z\t360.5\t241,242,243,244,245,246,247,248,249,250,251,252,253,254,255,256,257,258,259,260,261,262,263,264,265,266,267,268,269,270,271,272,273,274,275,276,277,278,279,280,281,282,283,284,285,286,287,288,289,290,291,292,293,294,295,296,297,298,299,300,301,302,303,304,305,306,307,308,309,310,311,312,313,314,315,316,317,318,319,320,321,322,323,324,325,326,327,328,329,330,331,332,333,334,335,336,337,338,339,340,341,342,343,344,345,346,347,348,349,350,351,352,353,354,355,356,357,358,359,360,361,362,363,364,365,366,367,368,369,370,371,372,373,374,375,376,377,378,379,380,381,382,383,384,385,386,387,388,389,390,391,392,393,394,395,396,397,398,399,400,401,402,403,404,405,406,407,408,409,410,411,412,413,414,415,416,417,418,419,420,421,422,423,424,425,426,427,428,429,430,431,432,433,434,435,436,437,438,439,440,441,442,443,444,445,446,447,448,449,450,451,452,453,454,455,456,457,458,459,460,461,462,463,464,465,466,467,468,469,470,471,472,473,474,475,476,477,478,479,480\t1.0333333333333334\t360.5\t360.5\t360.5\t360.5\t241,242,243,244,245,246,247,248,249,250,251,252,253,254,255,256,257,258,259,260,261,262,263,264,265,266,267,268,269,270,271,272,273,274,275,276,277,278,279,280,281,282,283,284,285,286,287,288,289,290,291,292,293,294,295,296,297,298,299,300,301,302,303,304,305,306,307,308,309,310,311,312,313,314,315,316,317,318,319,320,321,322,323,324,325,326,327,328,329,330,331,332,333,334,335,336,337,338,339,340,341,342,343,344,345,346,347,348,349,350,351,352,353,354,355,356,357,358,359,360,361,362,363,364,365,366,367,368,369,370,371,372,373,374,375,376,377,378,379,380,381,382,383,384,385,386,387,388,389,390,391,392,393,394,395,396,397,398,399,400,401,402,403,404,405,406,407,408,409,410,411,412,413,414,415,416,417,418,419,420,421,422,423,424,425,426,427,428,429,430,431,432,433,434,435,436,437,438,439,440,441,442,443,444,445,446,447,448,449,450,451,452,453,454,455,456,457,458,459,460,461,462,463,464,465,466,467,468,469,470,471,472,473,474,475,476,477,478,479,480\t360.5\t1.0\t360.5
                            2018-01-11T00:00:00.000000Z\tnull\t\tnull\tnull\tnull\tnull\tnull\t\tnull\tnull\tnull
                            2018-01-16T00:00:00.000000Z\tnull\t\tnull\tnull\tnull\tnull\tnull\t\tnull\tnull\tnull
                            2018-01-21T00:00:00.000000Z\tnull\t\tnull\tnull\tnull\tnull\tnull\t\tnull\tnull\tnull
                            2018-01-26T00:00:00.000000Z\tnull\t\tnull\tnull\tnull\tnull\tnull\t\tnull\tnull\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToFillNullWithExtraColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = """
                    select ts, avg(x), sum(x) from fromto
                    sample by 5d from '2017-12-20' to '2018-01-31' fill(null)
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              1 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              2 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20','2018-01-31')
                              stride: '5d'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                  values: [avg(x),sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg\tsum
                            2017-12-20T00:00:00.000000Z\tnull\tnull
                            2017-12-25T00:00:00.000000Z\tnull\tnull
                            2017-12-30T00:00:00.000000Z\t72.5\t10440
                            2018-01-04T00:00:00.000000Z\t264.5\t63480
                            2018-01-09T00:00:00.000000Z\t432.5\t41520
                            2018-01-14T00:00:00.000000Z\tnull\tnull
                            2018-01-19T00:00:00.000000Z\tnull\tnull
                            2018-01-24T00:00:00.000000Z\tnull\tnull
                            2018-01-29T00:00:00.000000Z\tnull\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToKeyedQuery() throws Exception {
        // Pins the optimizer rewrite shape (Long Top K above Async Group By
        // with a timestamp_floor_utc keyFunctions entry) so silent regressions
        // such as a cursor-path fallback, lost LIMIT pushdown, or parallelism
        // drop fail the test. Correctness is already covered by
        // SampleByTest#testSampleByFromToIsAllowedForKeyedQueries.
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = """
                    SELECT ts, count, s
                    FROM fromto
                    SAMPLE BY 5d FROM '2018-01-01' TO '2019-01-01'
                    LIMIT 6""";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation           | Table  | Workers |
                            -----------------------------------------------
                            |  0 | Limit               |        |       1 |
                            |  1 | └─Projection        |        |       1 |
                            |  2 |   └─Stream Group By |        |       1 |
                            |* 3 |     └─Interval Scan | fromto |       1 |
                            -----------------------------------------------
                            
                              0 - limit: 6
                              1 - columns: [ts, count, s]
                              2 - keys: [timestamp_floor_utc('5d', ts, '2018-01-01'::TIMESTAMP, '00:00', null) AS ts, s]
                                  values: [count()]
                              3 - intervals: ts in [2018-01-01, 2019-01-01)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Limit value: 6 skip-rows-max: 0 take-rows-max: 6
                                SelectedRecord
                                    Async Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('5d',ts,'2018-01-01T00:00:00.000Z')
                                      keys: [ts,s]
                                      keyFunctions: [timestamp_floor_utc('5d',ts,'2018-01-01T00:00:00.000Z')]
                                      values: [count(*)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: fromto
                                              intervals: [("2018-01-01T00:00:00.000000Z","2018-12-31T23:59:59.999999Z")]
                            """);
        });
    }

    @Test
    public void testSampleByFromToNotEnoughFillValues() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            // FILL(42) now broadcasts a single CONSTANT across multiple
            // aggregates, but a numeric constant cannot fill a VARCHAR-output
            // column (string_agg). The upfront type check rejects with a
            // targeted "fill value of type INT cannot fill column of type
            // VARCHAR" error, pointing at the fill literal.
            final String query =
                    "select ts, avg(x), " +
                            "string_agg(s, ',')," +
                            "avg(b)," +
                            "avg(e)," +
                            "avg(i)," +
                            "avg(f)," +
                            "avg(d)," +
                            "string_agg(str, ',')," +
                            "avg(a::double)," +
                            "avg(k::double)," +
                            "avg(t::double)," +
                            "avg(n::double)," +
                            "from fromto sample by 5d from '2018-01-01' to '2018-01-31' fill(42)";

            assertQuery(query)
                    .fails(218, "fill value of type INT cannot fill column of type VARCHAR");
        });
    }

    @Test
    public void testSampleByFromToParallelDeduceTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE 't' (" +
                            "  name SYMBOL capacity 256 CACHE," +
                            "  timestamp TIMESTAMP" +
                            ") timestamp (timestamp) PARTITION BY DAY;"
            );
            execute(
                    "INSERT INTO t (name, timestamp) VALUES" +
                            " ('a', '2023-09-01T00:00:00.000Z')," +
                            " ('a', '2023-09-01T00:10:00.000Z')"
            );

            assertQuery("""
                    SELECT timestamp+60000000 as 'timestamp', 0 AS extra_column, 0 AS extra_column2, first(name)\s
                    FROM t
                    WHERE name = 'a'
                    SAMPLE BY (1m);
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\textra_column\textra_column2\tfirst
                            2023-09-01T00:01:00.000000Z\t0\t0\ta
                            2023-09-01T00:11:00.000000Z\t0\t0\ta
                            """);

            assertQuery("select dateadd('d', 1, timestamp) timestamp, name, count() from t sample by 10m")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tname\tcount
                            2023-09-02T00:00:00.000000Z\ta\t1
                            2023-09-02T00:10:00.000000Z\ta\t1
                            """);

            assertQuery("select dateadd('d', 1, timestamp) timestamp, dateadd('d', 2, timestamp) timestamp2, name, count() from t sample by 10m")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\ttimestamp2\tname\tcount
                            2023-09-02T00:00:00.000000Z\t2023-09-03T00:00:00.000000Z\ta\t1
                            2023-09-02T00:10:00.000000Z\t2023-09-03T00:10:00.000000Z\ta\t1
                            """);

            assertQuery("select timestamp + 60000000 as 'timestamp', timestamp, count() from t where name = 'a' sample by (1m)")
                    .noLeakCheck()
                    .timestamp("timestamp1")
                    .noRandomAccess()
                    .returns("""
                            timestamp\ttimestamp1\tcount
                            2023-09-01T00:01:00.000000Z\t2023-09-01T00:00:00.000000Z\t1
                            2023-09-01T00:11:00.000000Z\t2023-09-01T00:10:00.000000Z\t1
                            """);

            assertQuery("select timestamp + 60000000 as 'timestamp1', timestamp, count() from t where name = 'a' sample by (1m)")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .returns("""
                            timestamp1\ttimestamp\tcount
                            2023-09-01T00:01:00.000000Z\t2023-09-01T00:00:00.000000Z\t1
                            2023-09-01T00:11:00.000000Z\t2023-09-01T00:10:00.000000Z\t1
                            """);

            assertQuery("select timestamp + 60000000 as 'timestamp', timestamp as 'timestamp1', count() from t where name = 'a' sample by (1m)")
                    .noLeakCheck()
                    .timestamp("timestamp1")
                    .noRandomAccess()
                    .returns("""
                            timestamp\ttimestamp1\tcount
                            2023-09-01T00:01:00.000000Z\t2023-09-01T00:00:00.000000Z\t1
                            2023-09-01T00:11:00.000000Z\t2023-09-01T00:10:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewrite() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = """
                    select ts, avg(x) from fromto
                    sample by 5d from '2017-12-20' to '2018-01-31' fill(null)
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              1 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x)]
                              2 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20','2018-01-31')
                              stride: '5d'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                  values: [avg(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg
                            2017-12-20T00:00:00.000000Z\tnull
                            2017-12-25T00:00:00.000000Z\tnull
                            2017-12-30T00:00:00.000000Z\t72.5
                            2018-01-04T00:00:00.000000Z\t264.5
                            2018-01-09T00:00:00.000000Z\t432.5
                            2018-01-14T00:00:00.000000Z\tnull
                            2018-01-19T00:00:00.000000Z\tnull
                            2018-01-24T00:00:00.000000Z\tnull
                            2018-01-29T00:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewriteMultipleFills() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = "select ts, avg(x), sum(x) from fromto\n" +
                    "sample by 5d from '2017-12-20' to '2018-01-31' fill(42, 41)";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [42, 41]
                                  range: ['2017-12-20', '2018-01-31')
                              1 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              2 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20','2018-01-31')
                              stride: '5d'
                              fill: value
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                  values: [avg(x),sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg\tsum
                            2017-12-20T00:00:00.000000Z\t42.0\t41
                            2017-12-25T00:00:00.000000Z\t42.0\t41
                            2017-12-30T00:00:00.000000Z\t72.5\t10440
                            2018-01-04T00:00:00.000000Z\t264.5\t63480
                            2018-01-09T00:00:00.000000Z\t432.5\t41520
                            2018-01-14T00:00:00.000000Z\t42.0\t41
                            2018-01-19T00:00:00.000000Z\t42.0\t41
                            2018-01-24T00:00:00.000000Z\t42.0\t41
                            2018-01-29T00:00:00.000000Z\t42.0\t41
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewritePostfill() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = "select ts, avg(x) from fromto\n" +
                    "sample by 5d to '2018-01-31' fill(null)";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL]
                                  range: [-inf, '2018-01-31')
                              1 - keys: [timestamp_floor_utc('5d', ts, null, '00:00', null) AS ts]
                                  values: [avg(x)]
                              2 - intervals: ts in [-inf, 2018-01-31)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: (null,'2018-01-31')
                              stride: '5d'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('5d',ts)]
                                  values: [avg(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("MIN","2018-01-30T23:59:59.999999Z")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg
                            2017-12-30T00:00:00.000000Z\t72.5
                            2018-01-04T00:00:00.000000Z\t264.5
                            2018-01-09T00:00:00.000000Z\t432.5
                            2018-01-14T00:00:00.000000Z\tnull
                            2018-01-19T00:00:00.000000Z\tnull
                            2018-01-24T00:00:00.000000Z\tnull
                            2018-01-29T00:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewritePrefill() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = "select ts, avg(x) from fromto\n" +
                    "sample by 5d from '2017-12-20' fill(null) ";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL]
                                  range: ['2017-12-20', +inf)
                              1 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x)]
                              2 - intervals: ts in [2017-12-20, +inf)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20',null)
                              stride: '5d'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                  values: [avg(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("2017-12-20T00:00:00.000000Z","MAX")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg
                            2017-12-20T00:00:00.000000Z\tnull
                            2017-12-25T00:00:00.000000Z\tnull
                            2017-12-30T00:00:00.000000Z\t72.5
                            2018-01-04T00:00:00.000000Z\t264.5
                            2018-01-09T00:00:00.000000Z\t432.5
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewriteWithExcept() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            execute(SampleByTest.FROM_TO_DDL.replace("fromto", "fromto2"));

            final String exceptAllQuery = """
                    select ts, avg(x), sum(x) from fromto sample by 5d from '2017-12-20' to '2018-01-31' fill(null)
                    except all
                    select ts, avg(x), sum(x) from fromto2 sample by 5d from '2017-12-20' to '2018-01-31' fill(null)
                    """;

            final String exceptQuery = exceptAllQuery.replace("except all", "except");

            assertQuery(exceptAllQuery)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation             | Table   | Workers |
                            --------------------------------------------------
                            |* 0 | Hash Anti Join        |         |       1 |
                            |  1 | ├─Fill                |         |       1 |
                            |  2 | │ └─Stream Group By   |         |       1 |
                            |* 3 | │   └─Interval Scan   | fromto  |       1 |
                            |  4 | └─Hash Build          |         |       1 |
                            |  5 |   └─Fill              |         |       1 |
                            |  6 |     └─Stream Group By |         |       1 |
                            |* 7 |       └─Interval Scan | fromto2 |       1 |
                            --------------------------------------------------
                            
                              0 - condition: ts = right.ts AND avg = right.avg AND sum = right.sum
                              1 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              2 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              3 - intervals: ts in [2017-12-20, 2018-01-31)
                              5 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              6 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              7 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - operation 4 keeps the keys of its rows
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Except All
                                Sample By Fill
                                  range: ('2017-12-20','2018-01-31')
                                  stride: '5d'
                                  fill: null
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                      values: [avg(x),sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: fromto
                                              intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                Hash
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '5d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x),sum(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto2
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);

            assertQuery(exceptAllQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("ts\tavg\tsum\n");

            assertQuery(exceptQuery)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation               | Table   | Workers |
                            ----------------------------------------------------
                            |  0 | Distinct                |         |       1 |
                            |* 1 | └─Hash Anti Join        |         |       1 |
                            |  2 |   ├─Fill                |         |       1 |
                            |  3 |   │ └─Stream Group By   |         |       1 |
                            |* 4 |   │   └─Interval Scan   | fromto  |       1 |
                            |  5 |   └─Hash Build          |         |       1 |
                            |  6 |     └─Fill              |         |       1 |
                            |  7 |       └─Stream Group By |         |       1 |
                            |* 8 |         └─Interval Scan | fromto2 |       1 |
                            ----------------------------------------------------
                            
                              1 - condition: ts = right.ts AND avg = right.avg AND sum = right.sum
                              2 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              3 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              4 - intervals: ts in [2017-12-20, 2018-01-31)
                              6 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              7 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              8 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - operation 5 keeps the keys of its rows
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Except
                                Sample By Fill
                                  range: ('2017-12-20','2018-01-31')
                                  stride: '5d'
                                  fill: null
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                      values: [avg(x),sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: fromto
                                              intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                Hash
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '5d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x),sum(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto2
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);

            assertQuery(exceptQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("ts\tavg\tsum\n");
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewriteWithIntersect() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            execute(SampleByTest.FROM_TO_DDL.replace("fromto", "fromto2"));

            final String intersectAllQuery = """
                    select ts, avg(x), sum(x) from fromto sample by 5d from '2017-12-20' to '2018-01-31' fill(null)
                    intersect all
                    select ts, avg(x), sum(x) from fromto2 sample by 5d from '2017-12-20' to '2018-01-31' fill(null)
                    """;

            final String intersectQuery = intersectAllQuery.replace("intersect all", "intersect");

            assertQuery(intersectAllQuery)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation             | Table   | Workers |
                            --------------------------------------------------
                            |* 0 | Hash Semi Join        |         |       1 |
                            |  1 | ├─Fill                |         |       1 |
                            |  2 | │ └─Stream Group By   |         |       1 |
                            |* 3 | │   └─Interval Scan   | fromto  |       1 |
                            |  4 | └─Hash Build          |         |       1 |
                            |  5 |   └─Fill              |         |       1 |
                            |  6 |     └─Stream Group By |         |       1 |
                            |* 7 |       └─Interval Scan | fromto2 |       1 |
                            --------------------------------------------------
                            
                              0 - condition: ts = right.ts AND avg = right.avg AND sum = right.sum
                              1 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              2 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              3 - intervals: ts in [2017-12-20, 2018-01-31)
                              5 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              6 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              7 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - operation 4 keeps the keys of its rows
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Intersect All
                                Sample By Fill
                                  range: ('2017-12-20','2018-01-31')
                                  stride: '5d'
                                  fill: null
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                      values: [avg(x),sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: fromto
                                              intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                Hash
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '5d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x),sum(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto2
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);

            assertQuery(intersectAllQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg\tsum
                            2017-12-20T00:00:00.000000Z\tnull\tnull
                            2017-12-25T00:00:00.000000Z\tnull\tnull
                            2017-12-30T00:00:00.000000Z\t72.5\t10440
                            2018-01-04T00:00:00.000000Z\t264.5\t63480
                            2018-01-09T00:00:00.000000Z\t432.5\t41520
                            2018-01-14T00:00:00.000000Z\tnull\tnull
                            2018-01-19T00:00:00.000000Z\tnull\tnull
                            2018-01-24T00:00:00.000000Z\tnull\tnull
                            2018-01-29T00:00:00.000000Z\tnull\tnull
                            """);

            assertQuery(intersectQuery)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation               | Table   | Workers |
                            ----------------------------------------------------
                            |  0 | Distinct                |         |       1 |
                            |* 1 | └─Hash Semi Join        |         |       1 |
                            |  2 |   ├─Fill                |         |       1 |
                            |  3 |   │ └─Stream Group By   |         |       1 |
                            |* 4 |   │   └─Interval Scan   | fromto  |       1 |
                            |  5 |   └─Hash Build          |         |       1 |
                            |  6 |     └─Fill              |         |       1 |
                            |  7 |       └─Stream Group By |         |       1 |
                            |* 8 |         └─Interval Scan | fromto2 |       1 |
                            ----------------------------------------------------
                            
                              1 - condition: ts = right.ts AND avg = right.avg AND sum = right.sum
                              2 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              3 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              4 - intervals: ts in [2017-12-20, 2018-01-31)
                              6 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              7 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              8 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - operation 5 keeps the keys of its rows
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Intersect
                                Sample By Fill
                                  range: ('2017-12-20','2018-01-31')
                                  stride: '5d'
                                  fill: null
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                      values: [avg(x),sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: fromto
                                              intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                Hash
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '5d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x),sum(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto2
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);

            assertQuery(intersectQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg\tsum
                            2017-12-20T00:00:00.000000Z\tnull\tnull
                            2017-12-25T00:00:00.000000Z\tnull\tnull
                            2017-12-30T00:00:00.000000Z\t72.5\t10440
                            2018-01-04T00:00:00.000000Z\t264.5\t63480
                            2018-01-09T00:00:00.000000Z\t432.5\t41520
                            2018-01-14T00:00:00.000000Z\tnull\tnull
                            2018-01-19T00:00:00.000000Z\tnull\tnull
                            2018-01-24T00:00:00.000000Z\tnull\tnull
                            2018-01-29T00:00:00.000000Z\tnull\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewriteWithJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            execute(SampleByTest.FROM_TO_DDL.replace("fromto", "fromto2"));


            final String query = """
                    select fromto.ts, avg(fromto.x)
                    from fromto
                    asof join fromto2
                    sample by 5d from '2017-12-20' to '2018-01-31' fill(null)
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------------
                            | Id | Operation                  | Table   | Workers |
                            -------------------------------------------------------
                            |  0 | Fill                       |         |       1 |
                            |  1 | └─Stream Group By          |         |       1 |
                            |  2 |   └─Asof Join Frame Lookup |         |       1 |
                            |* 3 |     ├─Interval Scan        | fromto  |       1 |
                            |  4 |     └─Table Scan           | fromto2 |       1 |
                            -------------------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              1 - keys: [timestamp_floor_utc('5d', fromto.ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(fromto.x)]
                              3 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20','2018-01-31')
                              stride: '5d'
                              fill: null
                                Encode sort light
                                  keys: [ts]
                                    GroupBy vectorized: false
                                      keys: [ts]
                                      values: [avg(fromto.x)]
                                        AsOf Join Fast
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: fromto2
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg
                            2017-12-20T00:00:00.000000Z\tnull
                            2017-12-25T00:00:00.000000Z\tnull
                            2017-12-30T00:00:00.000000Z\t72.5
                            2018-01-04T00:00:00.000000Z\t264.5
                            2018-01-09T00:00:00.000000Z\t432.5
                            2018-01-14T00:00:00.000000Z\tnull
                            2018-01-19T00:00:00.000000Z\tnull
                            2018-01-24T00:00:00.000000Z\tnull
                            2018-01-29T00:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewriteWithJoin2() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            execute(SampleByTest.FROM_TO_DDL.replace("fromto", "fromto2"));

            final String query = """
                    (select ts as five_days, avg(x) as five_days_avg from fromto sample by 5d from '2017-12-20' to '2018-01-31' fill(null))
                    asof join
                    (select ts as ten_days, avg(x) as ten_days_avg from fromto2 sample by 10d from '2017-12-20' to '2018-01-31' fill(null))
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation             | Table   | Workers |
                            --------------------------------------------------
                            |  0 | Projection            |         |       1 |
                            |  1 | └─Asof Join Sweep     |         |       1 |
                            |  2 |   ├─Fill              |         |       1 |
                            |  3 |   │ └─Stream Group By |         |       1 |
                            |* 4 |   │   └─Interval Scan | fromto  |       1 |
                            |  5 |   └─Fill              |         |       1 |
                            |  6 |     └─Stream Group By |         |       1 |
                            |* 7 |       └─Interval Scan | fromto2 |       1 |
                            --------------------------------------------------
                            
                              0 - columns: [_xQdbA1.five_days, _xQdbA1.five_days_avg, _xQdbA2.ten_days, _xQdbA2.ten_days_avg]
                              2 - stride: 5d
                                  fill: [NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              3 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS five_days]
                                  values: [avg(x) AS five_days_avg]
                              4 - intervals: ts in [2017-12-20, 2018-01-31)
                              5 - stride: 10d
                                  fill: [NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              6 - keys: [timestamp_floor_utc('10d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ten_days]
                                  values: [avg(x) AS ten_days_avg]
                              7 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by five_days
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                AsOf Join
                                  condition:\s
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '5d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [five_days]
                                          keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '10d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [ten_days]
                                          keyFunctions: [timestamp_floor_utc('10d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto2
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("five_days")
                    .returns("""
                            five_days\tfive_days_avg\tten_days\tten_days_avg
                            2017-12-20T00:00:00.000000Z\tnull\t2017-12-20T00:00:00.000000Z\tnull
                            2017-12-25T00:00:00.000000Z\tnull\t2017-12-20T00:00:00.000000Z\tnull
                            2017-12-30T00:00:00.000000Z\t72.5\t2017-12-30T00:00:00.000000Z\t192.5
                            2018-01-04T00:00:00.000000Z\t264.5\t2017-12-30T00:00:00.000000Z\t192.5
                            2018-01-09T00:00:00.000000Z\t432.5\t2018-01-09T00:00:00.000000Z\t432.5
                            2018-01-14T00:00:00.000000Z\tnull\t2018-01-09T00:00:00.000000Z\t432.5
                            2018-01-19T00:00:00.000000Z\tnull\t2018-01-19T00:00:00.000000Z\tnull
                            2018-01-24T00:00:00.000000Z\tnull\t2018-01-19T00:00:00.000000Z\tnull
                            2018-01-29T00:00:00.000000Z\tnull\t2018-01-29T00:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewriteWithKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            // Keyed FILL(NULL) on FROM-TO needs a bounded TO and a cardinality
            // cap (WHERE x <= 4) so the output can be asserted directly. The two
            // literal-key variants below cover the plain and with-offset shapes.
            final String shouldSucceedKeyedBounded = """
                    select ts, avg(x), s from fromto
                    where x <= 4
                    sample by 5d from '2017-12-20' to '2018-01-31' fill(null)\s""";

            final String shouldSucceedKeyedWithOffsetBounded = """
                    select ts, avg(x), s from fromto
                    where x <= 4
                    sample by 5d from '2017-12-20' to '2018-01-31' fill(null) align to calendar with offset '10:00'""";

            final String shouldSucceedKeyedBoundedResult = """
                    ts\tavg\ts
                    2017-12-20T00:00:00.000000Z\tnull\t4
                    2017-12-20T00:00:00.000000Z\tnull\t2
                    2017-12-20T00:00:00.000000Z\tnull\t1
                    2017-12-20T00:00:00.000000Z\tnull\t3
                    2017-12-25T00:00:00.000000Z\tnull\t4
                    2017-12-25T00:00:00.000000Z\tnull\t2
                    2017-12-25T00:00:00.000000Z\tnull\t1
                    2017-12-25T00:00:00.000000Z\tnull\t3
                    2017-12-30T00:00:00.000000Z\t4.0\t4
                    2017-12-30T00:00:00.000000Z\t2.0\t2
                    2017-12-30T00:00:00.000000Z\t1.0\t1
                    2017-12-30T00:00:00.000000Z\t3.0\t3
                    2018-01-04T00:00:00.000000Z\tnull\t4
                    2018-01-04T00:00:00.000000Z\tnull\t2
                    2018-01-04T00:00:00.000000Z\tnull\t1
                    2018-01-04T00:00:00.000000Z\tnull\t3
                    2018-01-09T00:00:00.000000Z\tnull\t4
                    2018-01-09T00:00:00.000000Z\tnull\t2
                    2018-01-09T00:00:00.000000Z\tnull\t1
                    2018-01-09T00:00:00.000000Z\tnull\t3
                    2018-01-14T00:00:00.000000Z\tnull\t4
                    2018-01-14T00:00:00.000000Z\tnull\t2
                    2018-01-14T00:00:00.000000Z\tnull\t1
                    2018-01-14T00:00:00.000000Z\tnull\t3
                    2018-01-19T00:00:00.000000Z\tnull\t4
                    2018-01-19T00:00:00.000000Z\tnull\t2
                    2018-01-19T00:00:00.000000Z\tnull\t1
                    2018-01-19T00:00:00.000000Z\tnull\t3
                    2018-01-24T00:00:00.000000Z\tnull\t4
                    2018-01-24T00:00:00.000000Z\tnull\t2
                    2018-01-24T00:00:00.000000Z\tnull\t1
                    2018-01-24T00:00:00.000000Z\tnull\t3
                    2018-01-29T00:00:00.000000Z\tnull\t4
                    2018-01-29T00:00:00.000000Z\tnull\t2
                    2018-01-29T00:00:00.000000Z\tnull\t1
                    2018-01-29T00:00:00.000000Z\tnull\t3
                    """;

            final String shouldSucceedKeyedWithOffsetBoundedResult = """
                    ts\tavg\ts
                    2017-12-20T10:00:00.000000Z\tnull\t4
                    2017-12-20T10:00:00.000000Z\tnull\t2
                    2017-12-20T10:00:00.000000Z\tnull\t1
                    2017-12-20T10:00:00.000000Z\tnull\t3
                    2017-12-25T10:00:00.000000Z\tnull\t4
                    2017-12-25T10:00:00.000000Z\tnull\t2
                    2017-12-25T10:00:00.000000Z\tnull\t1
                    2017-12-25T10:00:00.000000Z\tnull\t3
                    2017-12-30T10:00:00.000000Z\t4.0\t4
                    2017-12-30T10:00:00.000000Z\t2.0\t2
                    2017-12-30T10:00:00.000000Z\t1.0\t1
                    2017-12-30T10:00:00.000000Z\t3.0\t3
                    2018-01-04T10:00:00.000000Z\tnull\t4
                    2018-01-04T10:00:00.000000Z\tnull\t2
                    2018-01-04T10:00:00.000000Z\tnull\t1
                    2018-01-04T10:00:00.000000Z\tnull\t3
                    2018-01-09T10:00:00.000000Z\tnull\t4
                    2018-01-09T10:00:00.000000Z\tnull\t2
                    2018-01-09T10:00:00.000000Z\tnull\t1
                    2018-01-09T10:00:00.000000Z\tnull\t3
                    2018-01-14T10:00:00.000000Z\tnull\t4
                    2018-01-14T10:00:00.000000Z\tnull\t2
                    2018-01-14T10:00:00.000000Z\tnull\t1
                    2018-01-14T10:00:00.000000Z\tnull\t3
                    2018-01-19T10:00:00.000000Z\tnull\t4
                    2018-01-19T10:00:00.000000Z\tnull\t2
                    2018-01-19T10:00:00.000000Z\tnull\t1
                    2018-01-19T10:00:00.000000Z\tnull\t3
                    2018-01-24T10:00:00.000000Z\tnull\t4
                    2018-01-24T10:00:00.000000Z\tnull\t2
                    2018-01-24T10:00:00.000000Z\tnull\t1
                    2018-01-24T10:00:00.000000Z\tnull\t3
                    2018-01-29T10:00:00.000000Z\tnull\t4
                    2018-01-29T10:00:00.000000Z\tnull\t2
                    2018-01-29T10:00:00.000000Z\tnull\t1
                    2018-01-29T10:00:00.000000Z\tnull\t3
                    """;

            assertQuery(shouldSucceedKeyedBounded)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(shouldSucceedKeyedBoundedResult);
            assertQuery(shouldSucceedKeyedWithOffsetBounded)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(shouldSucceedKeyedWithOffsetBoundedResult);

            // Computed-key variants stay compile-only. Adding a TO clause
            // (needed for assertQueryNoLeakCheck) surfaces a pre-existing defect
            // in the keyed fast path for FUNCTION-typed projections like
            // concat('1', s): the cursor trips the defensive "data row timestamp
            // precedes next bucket" guard in SampleByFillCursor.hasNext() as
            // soon as iteration starts because the fast path computes bucket
            // boundaries for the computed-key shape differently from the
            // sampler's view of the data. Until that is fixed, the variants
            // still pin that compilation succeeds on both paths.
            final String shouldSucceedKeyedExpr = "select ts, avg(x), sum(x), concat('1', s) from fromto\n" +
                    "sample by 5d from '2017-12-20' fill(null) ";
            final String shouldSucceedKeyedExprWithOffset = "select ts, avg(x), sum(x), concat('1', s) from fromto\n" +
                    "sample by 5d from '2017-12-20' fill(null) align to calendar with offset '10:00'";
            select(shouldSucceedKeyedExpr).close();
            select(shouldSucceedKeyedExprWithOffset).close();

            final String shouldSucceedParallel = "select ts, avg(x), sum(x) from fromto\n" +
                    "sample by 5d from '2017-12-20' fill(null) ";

            final String shouldSucceedWithOffset = "select ts, avg(x), sum(x) from fromto\n" +
                    "sample by 5d from '2017-12-20' fill(null) align to calendar with offset '10:00'";

            final String shouldSucceedResult = """
                    ts\tavg\tsum
                    2017-12-20T00:00:00.000000Z\tnull\tnull
                    2017-12-25T00:00:00.000000Z\tnull\tnull
                    2017-12-30T00:00:00.000000Z\t72.5\t10440
                    2018-01-04T00:00:00.000000Z\t264.5\t63480
                    2018-01-09T00:00:00.000000Z\t432.5\t41520
                    """;

            assertQuery(shouldSucceedParallel)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', +inf)
                              1 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              2 - intervals: ts in [2017-12-20, +inf)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20',null)
                              stride: '5d'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                  values: [avg(x),sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("2017-12-20T00:00:00.000000Z","MAX")]
                            """);
            assertQuery(shouldSucceedParallel)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns(shouldSucceedResult);

            assertQuery(shouldSucceedWithOffset)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', +inf)
                              1 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              2 - intervals: ts in [2017-12-20, +inf)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20',null)
                              stride: '5d'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T10:00:00.000Z')]
                                  values: [avg(x),sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("2017-12-20T00:00:00.000000Z","MAX")]
                            """);
        });
    }

    @Test
    public void testOrderByAdvicePrunedAcrossMixedUnionChain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE union_mixed_a (x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE union_mixed_b (x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE union_mixed_c (x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO union_mixed_a VALUES (1, 1), (4, 4)");
            execute("INSERT INTO union_mixed_b VALUES (2, 2), (5, 5)");
            execute("INSERT INTO union_mixed_c VALUES (3, 3), (6, 6)");

            assertQuery("""
                    SELECT x FROM (
                        (SELECT x, ts FROM union_mixed_a)
                        UNION ALL
                        (SELECT x, ts FROM union_mixed_b)
                        UNION
                        (SELECT x + 0 AS x, ts FROM union_mixed_c)
                    ) ORDER BY ts DESC
                    """)
                    .withPlanNotContaining("Frame backward scan on: union_mixed_c")
                    // BATCH streams deduplication over a Merge Union All in ts desc order, eliminating Sort.
                    .withBatchPlanContaining("Stream Group By", "Merge Union All")
                    .withBatchPlanNotContaining("Sort")
                    .returns("""
                            x
                            6
                            5
                            4
                            3
                            2
                            1
                            """);
        });
    }

    @Test
    public void testSampleByFromToParallelSampleByRewriteWithUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            execute(SampleByTest.FROM_TO_DDL.replace("fromto", "fromto2"));

            final String unionAllQuery = "select *" +
                    "from (" +
                    "  select ts, avg(x), sum(x) from fromto sample by 5d from '2017-12-20' to '2018-01-31' fill(null) " +
                    "  union all " +
                    "  select ts, avg(x), sum(x) from fromto2 sample by 5d from '2017-12-20' to '2018-01-31' fill(null)" +
                    ")" +
                    "order by ts";

            final String unionQuery = unionAllQuery.replace("union all", "union");

            assertQuery(unionAllQuery)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation           | Table   | Workers |
                            ------------------------------------------------
                            |  0 | Merge Union All     |         |       1 |
                            |  1 | ├─Fill              |         |       1 |
                            |  2 | │ └─Stream Group By |         |       1 |
                            |* 3 | │   └─Interval Scan | fromto  |       1 |
                            |  4 | └─Fill              |         |       1 |
                            |  5 |   └─Stream Group By |         |       1 |
                            |* 6 |     └─Interval Scan | fromto2 |       1 |
                            ------------------------------------------------
                            
                              0 - order: ts
                              1 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              2 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              3 - intervals: ts in [2017-12-20, 2018-01-31)
                              4 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              5 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              6 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Union All Merge
                              order: [ts asc]
                              branches: 2
                                Sample By Fill
                                  range: ('2017-12-20','2018-01-31')
                                  stride: '5d'
                                  fill: null
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                      values: [avg(x),sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: fromto
                                              intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                Sample By Fill
                                  range: ('2017-12-20','2018-01-31')
                                  stride: '5d'
                                  fill: null
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                      values: [avg(x),sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: fromto2
                                              intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """
                    );

            assertQuery(unionAllQuery)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tavg\tsum
                            2017-12-20T00:00:00.000000Z\tnull\tnull
                            2017-12-20T00:00:00.000000Z\tnull\tnull
                            2017-12-25T00:00:00.000000Z\tnull\tnull
                            2017-12-25T00:00:00.000000Z\tnull\tnull
                            2017-12-30T00:00:00.000000Z\t72.5\t10440
                            2017-12-30T00:00:00.000000Z\t72.5\t10440
                            2018-01-04T00:00:00.000000Z\t264.5\t63480
                            2018-01-04T00:00:00.000000Z\t264.5\t63480
                            2018-01-09T00:00:00.000000Z\t432.5\t41520
                            2018-01-09T00:00:00.000000Z\t432.5\t41520
                            2018-01-14T00:00:00.000000Z\tnull\tnull
                            2018-01-14T00:00:00.000000Z\tnull\tnull
                            2018-01-19T00:00:00.000000Z\tnull\tnull
                            2018-01-19T00:00:00.000000Z\tnull\tnull
                            2018-01-24T00:00:00.000000Z\tnull\tnull
                            2018-01-24T00:00:00.000000Z\tnull\tnull
                            2018-01-29T00:00:00.000000Z\tnull\tnull
                            2018-01-29T00:00:00.000000Z\tnull\tnull
                            """);

            assertQuery(unionQuery)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation               | Table   | Workers |
                            ----------------------------------------------------
                            |  0 | Sort                    |         |       1 |
                            |  1 | └─Group By              |         |       1 |
                            |  2 |   └─Merge Union All     |         |       1 |
                            |  3 |     ├─Fill              |         |       1 |
                            |  4 |     │ └─Stream Group By |         |       1 |
                            |* 5 |     │   └─Interval Scan | fromto  |       1 |
                            |  6 |     └─Fill              |         |       1 |
                            |  7 |       └─Stream Group By |         |       1 |
                            |* 8 |         └─Interval Scan | fromto2 |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [ts]
                              1 - keys: [ts, avg, sum]
                                  values: []
                              2 - order: ts
                              3 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              4 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              5 - intervals: ts in [2017-12-20, 2018-01-31)
                              6 - stride: 5d
                                  fill: [NULL, NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              7 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(x), sum(x)]
                              8 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [ts]
                                Union
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '5d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x),sum(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                                    Sample By Fill
                                      range: ('2017-12-20','2018-01-31')
                                      stride: '5d'
                                      fill: null
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                          values: [avg(x),sum(x)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: fromto2
                                                  intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """
                    );

            assertQuery(unionQuery)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg\tsum
                            2017-12-20T00:00:00.000000Z\tnull\tnull
                            2017-12-25T00:00:00.000000Z\tnull\tnull
                            2017-12-30T00:00:00.000000Z\t72.5\t10440
                            2018-01-04T00:00:00.000000Z\t264.5\t63480
                            2018-01-09T00:00:00.000000Z\t432.5\t41520
                            2018-01-14T00:00:00.000000Z\tnull\tnull
                            2018-01-19T00:00:00.000000Z\tnull\tnull
                            2018-01-24T00:00:00.000000Z\tnull\tnull
                            2018-01-29T00:00:00.000000Z\tnull\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToPlansWithRewrite() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table tbl (
                      ts timestamp,
                      price double
                    ) timestamp(ts) partition by day wal;""");
            drainWalQueue();
            assertQuery("select ts, avg(price) from tbl sample by 5m from '2018-01-01' to '2019-01-01'")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Stream Group By |       |       1 |
                            |* 1 | └─Interval Scan | tbl   |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp_floor_utc('5m', ts, '2018-01-01'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(price)]
                              1 - intervals: ts in [2018-01-01, 2019-01-01)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('5m',ts,'2018-01-01T00:00:00.000Z')]
                              values: [avg(price)]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: tbl
                                      intervals: [("2018-01-01T00:00:00.000000Z","2018-12-31T23:59:59.999999Z")]
                            """);
            assertQuery("select ts, avg(price) from tbl sample by 5m from '2018-01-01'")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Stream Group By |       |       1 |
                            |* 1 | └─Interval Scan | tbl   |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp_floor_utc('5m', ts, '2018-01-01'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [avg(price)]
                              1 - intervals: ts in [2018-01-01, +inf)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('5m',ts,'2018-01-01T00:00:00.000Z')]
                              values: [avg(price)]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: tbl
                                      intervals: [("2018-01-01T00:00:00.000000Z","MAX")]
                            """);
            assertQuery("select ts, avg(price) from tbl sample by 5m to '2019-01-01'")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Stream Group By |       |       1 |
                            |* 1 | └─Interval Scan | tbl   |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp_floor_utc('5m', ts, null, '00:00', null) AS ts]
                                  values: [avg(price)]
                              1 - intervals: ts in [-inf, 2019-01-01)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('5m',ts)]
                              values: [avg(price)]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: tbl
                                      intervals: [("MIN","2018-12-31T23:59:59.999999Z")]
                            """);
            assertQuery("select ts, avg(price) from tbl sample by 5m")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Stream Group By |       |       1 |
                            |  1 | └─Table Scan    | tbl   |       1 |
                            ------------------------------------------
                            
                              0 - keys: [timestamp_floor_utc('5m', ts, null, '00:00', null) AS ts]
                                  values: [avg(price)]
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('5m',ts)]
                              values: [avg(price)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tbl
                            """);
        });

    }

    @Test
    public void testSampleByFromToWithAliases() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = "select ts as five_days, avg(x) as five_days_avg from fromto \n" +
                    "sample by 5d from '2017-12-20' to '2018-01-31' fill(null)";

            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Fill              |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | fromto |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 5d
                                  fill: [NULL]
                                  range: ['2017-12-20', '2018-01-31')
                              1 - keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '00:00', null) AS five_days]
                                  values: [avg(x) AS five_days_avg]
                              2 - intervals: ts in [2017-12-20, 2018-01-31)
                            
                            Note
                              - output ordered by five_days
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: ('2017-12-20','2018-01-31')
                              stride: '5d'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [five_days]
                                  keyFunctions: [timestamp_floor_utc('5d',ts,'2017-12-20T00:00:00.000Z')]
                                  values: [avg(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: fromto
                                          intervals: [("2017-12-20T00:00:00.000000Z","2018-01-30T23:59:59.999999Z")]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("five_days")
                    .returns("""
                            five_days\tfive_days_avg
                            2017-12-20T00:00:00.000000Z\tnull
                            2017-12-25T00:00:00.000000Z\tnull
                            2017-12-30T00:00:00.000000Z\t72.5
                            2018-01-04T00:00:00.000000Z\t264.5
                            2018-01-09T00:00:00.000000Z\t432.5
                            2018-01-14T00:00:00.000000Z\tnull
                            2018-01-19T00:00:00.000000Z\tnull
                            2018-01-24T00:00:00.000000Z\tnull
                            2018-01-29T00:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByFromToWithAndWithoutOffset() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);

            final String parallel = "select ts, avg(x) from fromto\n" +
                    "sample by 1w from '2017-12-20' to '2018-01-31' fill(null)";

            final String withOffset = parallel + " align to calendar with offset '10:00'";

            assertQuery(parallel)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg
                            2017-12-20T00:00:00.000000Z\tnull
                            2017-12-27T00:00:00.000000Z\t48.5
                            2018-01-03T00:00:00.000000Z\t264.5
                            2018-01-10T00:00:00.000000Z\t456.5
                            2018-01-17T00:00:00.000000Z\tnull
                            2018-01-24T00:00:00.000000Z\tnull
                            """);
            assertQuery(withOffset)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tavg
                            2017-12-20T10:00:00.000000Z\tnull
                            2017-12-27T10:00:00.000000Z\t58.5
                            2018-01-03T10:00:00.000000Z\t284.5
                            2018-01-10T10:00:00.000000Z\t466.5
                            2018-01-17T10:00:00.000000Z\tnull
                            2018-01-24T10:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByGroupByFillNone() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE 'trades' (
                      symbol SYMBOL capacity 256 CACHE,
                      side SYMBOL capacity 256 CACHE,
                      price DOUBLE,
                      amount DOUBLE,
                      timestamp TIMESTAMP
                    ) timestamp (timestamp) PARTITION BY DAY WAL;""");

            assertQuery("""
                    SELECT last(price) value, symbol, timestamp\s
                    FROM trades
                    WHERE timestamp >= '2024-08-11T10:13:00'\s
                    AND timestamp < '2024-08-11T10:16:00'\s
                    AND (symbol LIKE ('BTC-USD'))\s
                    SAMPLE BY 1m FILL(NONE) ALIGN TO CALENDAR""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation         | Table  | Workers |
                            ---------------------------------------------
                            |  0 | Projection        |        |       1 |
                            |  1 | └─Stream Group By |        |       1 |
                            |* 2 |   └─Interval Scan | trades |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [value, symbol, timestamp]
                              1 - keys: [symbol, timestamp_floor_utc('1m', timestamp, null, '00:00', null) AS timestamp]
                                  values: [last(price) AS value]
                              2 - intervals: timestamp in [2024-08-11T10:13:00Z, 2024-08-11T10:16:00Z)
                                  filter: symbol LIKE 'BTC-USD'
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Async Stream Group By workers: 1
                                  segmentKey: timestamp_floor_utc('1m',timestamp)
                                  keys: [symbol,timestamp]
                                  keyFunctions: [timestamp_floor_utc('1m',timestamp)]
                                  values: [last(price)]
                                  filter: symbol ~ BTC-USD [state-shared]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: trades
                                          intervals: [("2024-08-11T10:13:00.000000Z","2024-08-11T10:15:59.999999Z")]
                            """);
        });
    }

    @Test
    public void testSampleByJoinSubqueryQuotedDottedAliasResolvesTimestampPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, ts TIMESTAMP)");
            execute("CREATE TABLE y (id INT, ts TIMESTAMP_NS)");
            execute("CREATE TABLE r_us (ts TIMESTAMP)");
            execute("CREATE TABLE r_ns (ts TIMESTAMP_NS)");
            execute("INSERT INTO x VALUES (1, '1970-01-01T00:01:00.000000Z')");
            execute("INSERT INTO y VALUES (1, '1970-01-01T00:01:00.000000000Z')");
            execute("INSERT INTO r_us VALUES ('1970-01-01T00:01:00.000000Z')");
            execute("INSERT INTO r_ns VALUES ('1970-01-01T00:01:00.000000000Z')");

            // Quoted dotted table alias "y.t".ts in a SAMPLE BY join subquery resolves y.ts as TIMESTAMP_NS:
            // numeric filter 60_000_000_000 (1m in ns) matches r_us (60_000_000 us) when converted and
            // pushes directly onto r_ns (TIMESTAMP_NS) without corrupting r_us as 60_000_000_000 us.
            assertQuery("""
                    SELECT a.ts, r_us.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT "y.t".ts AS ts FROM x JOIN y "y.t" ON x.id = "y.t".id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_us ON a.ts = r_us.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("""
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: r_us
                            """)
                    .withBatchPlanContaining("|  11 |     └─Table Scan           | r_us")
                    .withBatchPlanNotContaining("r_us.ts = 60000000000")
                    .returns("""
                            ts\tts1
                            1970-01-01T00:01:00.000000000Z\t1970-01-01T00:01:00.000000Z
                            """);

            assertQuery("""
                    SELECT a.ts, r_ns.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT "y.t".ts AS ts FROM x JOIN y "y.t" ON x.id = "y.t".id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_ns ON a.ts = r_ns.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("""
                                          filter: ts=60000000000L
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: r_ns
                            """)
                    .withBatchPlanContaining("|* 11 |     └─Table Scan           | r_ns", "r_ns.ts = 60000000000")
                    .returns("""
                            ts\tts1
                            1970-01-01T00:01:00.000000000Z\t1970-01-01T00:01:00.000000000Z
                            """);
        });
    }

    @Test
    public void testSampleByOnSubqueryWithFill() throws Exception {
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            final String query = """
                    SELECT ts, avg(x) FROM (
                      SELECT ts, x FROM fromto WHERE x <= 4
                    ) timestamp(ts) SAMPLE BY 1d FILL(NULL)""";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Fill           |        |       1 |
                            |  1 | └─Sample By    |        |       1 |
                            |* 2 |   └─Table Scan | fromto |       1 |
                            ------------------------------------------
                            
                              0 - stride: 1d
                                  fill: [NULL]
                              1 - stride: 1d
                                  keys: [ts]
                                  values: [avg(x)]
                                  align: calendar
                                  offset: '00:00'
                              2 - filter: x <= 4
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              stride: '1d'
                              fill: null
                                Sample By
                                  fill: none
                                  values: [avg(x)]
                                    Async JIT Filter workers: 1
                                      filter: 4>=x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: fromto
                            """);
        });
    }

    @Test
    public void testSampleByOnSubqueryWithFillFromTo() throws Exception {
        // Pins two related fixes for the subquery + SAMPLE BY + FROM/TO + FILL combination:
        //
        // 1. SAMPLE BY FROM/TO rewriting (SampleByBinder owns it now) used
        //    to NPE on a sub-query source because the source has no table
        //    name to prefix the timestamp with.
        //
        // 2. SampleByFillValueNotKeyedRecordCursor toggles record.current
        //    between functionsA (data) and functionsB (placeholder/NULL)
        //    during iteration. Without resetting back to functionsA in
        //    toTop()/of(), a second cursor open after a run that emitted
        //    at least one fill row reads through the placeholder side and
        //    returns all NULLs. This combination only used the legacy
        //    factory (the new SampleByFillRecordCursorFactory fast-path
        //    handles direct-table FROM/TO + FILL), so subquery + FROM/TO +
        //    FILL was the only path that surfaced the cursor-reuse bug.
        //
        // assertQueryNoLeakCheck drives factory.getCursor() twice via
        // assertFactoryCursor, which is what surfaces fix 2.
        assertMemoryLeak(() -> {
            execute(SampleByTest.FROM_TO_DDL);
            assertQuery("""
                    SELECT ts, avg(x) FROM (
                      SELECT ts, x FROM fromto WHERE x <= 4
                    ) timestamp(ts) SAMPLE BY 1h FROM '2018-01-01T00:00:00' TO '2018-01-01T03:00:00' FILL(NULL)""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tavg
                            2018-01-01T00:00:00.000000Z\t1.5
                            2018-01-01T01:00:00.000000Z\t3.5
                            2018-01-01T02:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByTimezone() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y (x int, ts timestamp) timestamp(ts);");
            final String query = "select ts, avg(x) from y\n" +
                    "sample by 5d from '2017-12-20' align to calendar time zone 'Europe/London' with offset '10:00'";

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [ts]
                              Project
                                columns: [ts, avg]
                                Aggregate
                                  keys: [timestamp_floor_utc('5d', ts, '2017-12-20'::TIMESTAMP, '10:00', 'Europe/London') AS ts]
                                  values: [avg(x) AS avg]
                                  Filter
                                    predicate: ts >= 1513728000000000::TIMESTAMP
                                    Scan
                                      table: y
                                      columns: [x, ts]
                            """);
        });
    }

    @Test
    public void testScalarSubqueryDoesNotBreakJsonExtract() throws Exception {
        assertMemoryLeak(() -> {
            execute(tradesDdl);
            assertQuery("""
                    SELECT * FROM trades
                    WHERE timestamp = (SELECT max(timestamp) FROM "trades")
                    ORDER BY timestamp DESC;""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation          | Table  | Workers |
                            ----------------------------------------------
                            |* 0 | Interval Scan      | trades |       1 |
                            |  1 | └─Subquery #1      |        |       1 |
                            |  2 |   └─Group By       |        |       1 |
                            |  3 |     └─Limit        |        |       1 |
                            |  4 |       └─Table Scan | trades |       1 |
                            ----------------------------------------------
                            
                              0 - intervals: timestamp = (subquery #1)
                                  order: timestamp desc
                              2 - values: [max(timestamp)]
                              3 - limit: 1
                              4 - order: timestamp desc
                            
                            Note
                              - output ordered by timestamp desc
                            """)
                    .assertsPlan("""
                            PageFrame
                                Row backward scan
                                Interval backward scan on: trades
                                  intervals: []
                            """);

            assertQuery("""
                    SELECT * FROM trades
                    WHERE timestamp = CAST((SELECT max(timstamp) FROM "trades") AS LONG)
                    ORDER BY timestamp DESC""")
                    .fails(56, "Invalid column");

            final String castSubquerySql = """
                    SELECT * FROM trades
                    WHERE timestamp = CAST((SELECT max(timestamp) FROM "trades") AS LONG)
                    ORDER BY timestamp DESC;""";
            if (isBatchEngine()) {
                assertQuery(castSubquerySql)
                        .fails(45, "scalar sub-query is not supported inside CAST");
            } else {
                assertQuery(castSubquerySql)
                        .fails(39, "there is no matching function");
            }
        });
    }

    @Test
    public void testSelectMultipleColumnsIncludingLastFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, LAST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, LAST]
                              Aggregate
                                keys: [x]
                                values: [last(ts) AS LAST]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [last(ts) AS LAST]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [x]
                              values: [last(ts)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testSelectMultipleColumnsIncludingMaxFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, MAX(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, MAX]
                              Aggregate
                                keys: [x]
                                values: [max(ts) AS MAX]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [max(ts) AS MAX]
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: true workers: 1
                              keys: [x]
                              values: [max_designated(ts)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testSelectMultipleColumnsIncludingMinFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, MIN(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, MIN]
                              Aggregate
                                keys: [x]
                                values: [min(ts) AS MIN]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [min(ts) AS MIN]
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: true workers: 1
                              keys: [x]
                              values: [min_designated(ts)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testSelectingMultipleColumnsIncludingFirstFunctionOnDesignatedTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select x, FIRST(ts) from y";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [x, FIRST]
                              Aggregate
                                keys: [x]
                                values: [first(ts) AS FIRST]
                                Scan
                                  table: y
                                  columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  values: [first(ts) AS FIRST]
                            """)
                    .assertsPlan("""
                            Async Group By workers: 1
                              keys: [x]
                              values: [first(ts)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testSetOperationColumnTypeOfOperandWithFewerColumns() throws Exception {
        // The optimiser types u.c for the filter after the RIGHT join before it checks that every operand of the
        // union has as many columns as the first. The later operand has no c, so c has no type, and the query fails
        // on the column count.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, c INT)");
            execute("CREATE TABLE a (k INT)");
            assertExceptionNoLeakCheck(
                    "SELECT * FROM (SELECT k, c FROM t UNION ALL SELECT k FROM t) u RIGHT JOIN a ON a.k = u.k WHERE u.c > 0",
                    44,
                    "queries have different number of columns"
            );
        });
    }

    @Test
    public void testSingleCountDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y (x int, ts timestamp) timestamp(ts) partition by day;");
            final String queryA = "select count_distinct(x) from y;";
            final String queryB = "select count(distinct x) from y;";
            assertQuery(queryA)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [count_distinct]
                              Aggregate
                                keys: []
                                values: [count() AS count_distinct]
                                Aggregate
                                  keys: [x]
                                  values: []
                                  Filter
                                    predicate: null != x
                                    Scan
                                      table: y
                                      columns: [x]
                            """);
            String expectedPlan = """
                    Count
                        Async JIT Group By workers: 1
                          keys: [x]
                          filter: x!=null
                            PageFrame
                                Row forward scan
                                Frame forward scan on: y
                    """;
            assertQuery(queryA)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count() AS count_distinct]
                                  keys: [x]
                              1 - filter: null != x
                            """)
                    .assertsPlan(expectedPlan);
            assertQuery(queryB)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count() AS count_distinct]
                                  keys: [x]
                              1 - filter: null != x
                            """)
                    .assertsPlan(expectedPlan);
        });
    }

    @Test
    public void testTimestampDateaddBasicQuery() throws Exception {
        // Verify basic dateadd query works correctly and timestamp is auto-detected
        // The dateadd on the designated timestamp is recognized and 'ts' becomes the timestamp column
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");
            execute("insert into trades values (100, 10, '2022-01-01T00:00:00.000000Z');");
            execute("insert into trades values (150, 20, '2022-06-15T12:00:00.000000Z');");
            execute("insert into trades values (200, 30, '2023-01-01T00:00:00.000000Z');");

            // Query without explicit timestamp() annotation - timestamp is auto-detected from dateadd
            final String query = "SELECT dateadd('h', -1, timestamp) as ts, price, amount FROM trades";

            // ts is now the timestamp column (auto-detected from dateadd)
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tprice\tamount
                            2021-12-31T23:00:00.000000Z\t100.0\t10.0
                            2022-06-15T11:00:00.000000Z\t150.0\t20.0
                            2022-12-31T23:00:00.000000Z\t200.0\t30.0
                            """);
        });
    }

    @Test
    public void testTimestampEndpointOverSubQueryMatchesTheTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE y AS (SELECT x::INT x, timestamp_sequence('2024-01-01', 3_600_000_000L) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW v AS (SELECT * FROM y)");
            execute("CREATE VIEW vf AS (SELECT * FROM y WHERE x > 10)");
            for (String f : new String[]{"min", "max", "first", "last"}) {
                final String[][] cases = {
                        {f + "(ts) FROM y WHERE x > 10", f + "(ts) FROM (SELECT * FROM y WHERE x > 10)"},
                        {f + "(ts) FROM y WHERE x > 10", f + "(ts) FROM (SELECT * FROM (SELECT * FROM y) WHERE x > 10)"},
                        {f + "(ts) FROM y WHERE x > 10 AND x < 20", f + "(ts) FROM (SELECT * FROM (SELECT * FROM y WHERE x > 10) WHERE x < 20)"},
                        {f + "(ts) FROM y WHERE x > 10", f + "(ts) FROM vf"},
                        {f + "(ts) FROM y WHERE x > 10", f + "(ts) FROM v WHERE x > 10"},
                        {f + "(ts) FROM y", f + "(ts) FROM (SELECT * FROM y)"},
                        {f + "(ts) FROM y", f + "(ts) FROM v"},
                        {f + "(ts) FROM y WHERE x = -1", f + "(ts) FROM (SELECT * FROM y WHERE x = -1)"},
                };
                for (String[] c : cases) {
                    assertSqlCursors("SELECT " + c[0], "SELECT " + c[1]);
                    final StringSink plan = new StringSink();
                    printSql("EXPLAIN SELECT " + c[1], plan);
                    if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                        // BATCH executes keyless min/max/first/last(ts) via Group By rather than LEGACY Timestamp Endpoint.
                        Assert.assertTrue(plan.toString(), Chars.contains(plan, "Group By"));
                    } else {
                        Assert.assertTrue(plan.toString(), Chars.contains(plan, "Timestamp Endpoint"));
                    }
                }
                assertSqlCursors("SELECT " + f + "(ts) FROM y WHERE x > 10", "WITH c AS (SELECT * FROM y WHERE x > 10) SELECT " + f + "(ts) FROM c");
            }
            // the row each aggregate reads, from the 100 hours of the table
            final String[][] values = {
                    {"SELECT first(ts) FROM (SELECT * FROM y ORDER BY x DESC)", "first\n2024-01-05T03:00:00.000000Z\n"},
                    {"SELECT last(ts) FROM (SELECT * FROM y ORDER BY x DESC)", "last\n2024-01-01T00:00:00.000000Z\n"},
                    {"SELECT last(ts) FROM (SELECT * FROM y LIMIT 5)", "last\n2024-01-01T04:00:00.000000Z\n"},
                    {"SELECT max(ts) FROM (SELECT * FROM y LIMIT 5)", "max\n2024-01-01T04:00:00.000000Z\n"},
                    {"SELECT min(ts) FROM (SELECT * FROM y LIMIT -5)", "min\n2024-01-04T23:00:00.000000Z\n"},
                    {"SELECT max(ts) FROM (SELECT dateadd('d', 1, ts) ts FROM y)", "max\n2024-01-06T03:00:00.000000Z\n"},
                    {"SELECT max(ts) FROM (SELECT * FROM y WHERE x = -1)", "max\n\n"},
                    {"SELECT max(t) FROM (SELECT ts t FROM y WHERE x < 3)", "max\n2024-01-01T01:00:00.000000Z\n"},
            };
            final StringSink sink = new StringSink();
            for (String[] c : values) {
                printSql(c[0], sink);
                TestUtils.assertEquals(c[0], c[1], sink);
            }
        });
    }

    @Test
    public void testTimestampOffsetRewriteModelBasic() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");

            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('h', -1, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts in '2022'
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts, price, amount]
                              Project
                                columns: [dateadd('h', -1, timestamp) AS ts, price, amount]
                                Filter
                                  predicate: in(dateadd('h', -1, timestamp), '2022')
                                  Scan
                                    table: trades
                                    columns: [timestamp, price, amount]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation       | Table  | Workers |
                            -------------------------------------------
                            |  0 | Projection      |        |       1 |
                            |* 1 | └─Interval Scan | trades |       1 |
                            -------------------------------------------
                            
                              0 - columns: [dateadd('h', -1, timestamp) AS ts, price, amount]
                              1 - intervals: timestamp in [2022-01-01T01:00:00Z, 2023-01-01T01:00:00Z)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [dateadd('h',-1,timestamp),price,amount]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2022-01-01T01:00:00.000000Z","2023-01-01T00:59:59.999999Z")]
                            """);
        });
    }

    @Test
    public void testTimestampOffsetRewriteModelDaysUnit() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");

            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('d', -3, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts >= '2022-01-01' AND ts < '2022-12-31'
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts, price, amount]
                              Project
                                columns: [dateadd('d', -3, timestamp) AS ts, price, amount]
                                Filter
                                  predicate: and(dateadd('d', -3, timestamp) >= '2022-01-01'::TIMESTAMP, dateadd('d', -3, timestamp) < '2022-12-31'::TIMESTAMP)
                                  Scan
                                    table: trades
                                    columns: [timestamp, price, amount]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation       | Table  | Workers |
                            -------------------------------------------
                            |  0 | Projection      |        |       1 |
                            |* 1 | └─Interval Scan | trades |       1 |
                            -------------------------------------------
                            
                              0 - columns: [dateadd('d', -3, timestamp) AS ts, price, amount]
                              1 - intervals: timestamp in [2022-01-04, 2023-01-03)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [dateadd('d',-3,timestamp),price,amount]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2022-01-04T00:00:00.000000Z","2023-01-02T23:59:59.999999Z")]
                            """);
        });
    }

    @Test
    public void testTimestampOffsetRewriteModelNoOffsetNoPush() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");

            final String query = """
                    SELECT * FROM (
                        (SELECT timestamp as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts in '2022'
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [timestamp AS ts, price, amount]
                              Filter
                                predicate: in(timestamp, '2022')
                                Scan
                                  table: trades
                                  columns: [timestamp, price, amount]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation       | Table  | Workers |
                            -------------------------------------------
                            |  0 | Projection      |        |       1 |
                            |* 1 | └─Interval Scan | trades |       1 |
                            -------------------------------------------
                            
                              0 - columns: [timestamp AS ts, price, amount]
                              1 - intervals: timestamp in [2022-01-01, 2023-01-01)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2022-01-01T00:00:00.000000Z","2022-12-31T23:59:59.999999Z")]
                            """);
        });
    }

    @Test
    public void testTimestampOffsetRewriteModelNonConstantNotWrapped() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, offset_val int, timestamp timestamp) timestamp(timestamp);");

            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('h', offset_val, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts in '2022'
                    """;

            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts, price, amount]
                              Filter
                                predicate: in(ts, '2022')
                                Project
                                  columns: [dateadd('h', offset_val, timestamp) AS ts, price, amount]
                                  Scan
                                    table: trades
                                    columns: [offset_val, timestamp, price, amount]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation      | Table  | Workers |
                            ------------------------------------------
                            |  0 | Projection     |        |       1 |
                            |  1 | └─Projection   |        |       1 |
                            |* 2 |   └─Table Scan | trades |       1 |
                            ------------------------------------------
                            
                              0 - columns: [ts, price, amount]
                              1 - columns: [dateadd('h', offset_val, timestamp) AS ts, price, amount]
                              2 - filter: dateadd('h', offset_val, timestamp) IN ('2022')
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: ts in [1640995200000000,1672531199999999]
                                    VirtualRecord
                                      functions: [memoize(dateadd('h',offset_val,timestamp)),price,amount]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                            """);
        });
    }

    @Test
    public void testTimestampOffsetRewriteModelWithPositiveOffset() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");

            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('h', 1, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts >= '2022-01-01'
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [ts, price, amount]
                              Project
                                columns: [dateadd('h', 1, timestamp) AS ts, price, amount]
                                Filter
                                  predicate: dateadd('h', 1, timestamp) >= '2022-01-01'::TIMESTAMP
                                  Scan
                                    table: trades
                                    columns: [timestamp, price, amount]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation       | Table  | Workers |
                            -------------------------------------------
                            |  0 | Projection      |        |       1 |
                            |* 1 | └─Interval Scan | trades |       1 |
                            -------------------------------------------
                            
                              0 - columns: [dateadd('h', 1, timestamp) AS ts, price, amount]
                              1 - intervals: timestamp in [2021-12-31T23:00:00Z, +inf)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [dateadd('h',1,timestamp),price,amount]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2021-12-31T23:00:00.000000Z","MAX")]
                            """);
        });
    }

    @Test
    public void testTimestampPredicateNotPushedWithoutOffset() throws Exception {
        // Test that regular timestamp predicates still work normally
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");
            execute("insert into trades values (100, 10, '2022-01-01T00:00:00.000000Z');");
            execute("insert into trades values (150, 20, '2022-06-15T12:00:00.000000Z');");
            execute("insert into trades values (200, 30, '2023-01-01T00:00:00.000000Z');");

            // Query without dateadd - just a direct column rename
            final String query = """
                    SELECT * FROM (
                        (SELECT timestamp as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts in '2022'
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .sizeMayVary()
                    .returns("""
                            ts\tprice\tamount
                            2022-01-01T00:00:00.000000Z\t100.0\t10.0
                            2022-06-15T12:00:00.000000Z\t150.0\t20.0
                            """);
        });
    }

    @Test
    public void testTimestampPredicatePushdownMultiplePredicates() throws Exception {
        // Test with multiple timestamp predicates
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");
            execute("insert into trades values (100, 10, '2022-01-01T10:00:00.000000Z');");
            execute("insert into trades values (150, 20, '2022-06-15T12:00:00.000000Z');");
            execute("insert into trades values (200, 30, '2022-12-31T23:00:00.000000Z');");

            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('h', -1, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts >= '2022-01-01T08:00:00' AND ts < '2022-06-15T12:00:00'
                    """;

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .sizeMayVary()
                    .returns("""
                            ts\tprice\tamount
                            2022-01-01T09:00:00.000000Z\t100.0\t10.0
                            2022-06-15T11:00:00.000000Z\t150.0\t20.0
                            """);
        });
    }

    @Test
    public void testTimestampPredicatePushdownNonConstantOffsetNotPushed() throws Exception {
        // Test that non-constant dateadd offsets are not pushed
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, offset_val int, timestamp timestamp) timestamp(timestamp);");
            execute("insert into trades values (100, 10, 1, '2022-01-01T00:00:00.000000Z');");

            // Query with non-constant offset (should not be pushed)
            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('h', offset_val, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts in '2022'
                    """;

            // This query should still work, just without optimization
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .sizeMayVary()
                    .returns("""
                            ts\tprice\tamount
                            2022-01-01T01:00:00.000000Z\t100.0\t10.0
                            """);
        });
    }

    @Test
    public void testTimestampPredicatePushdownWithDateaddOffset() throws Exception {
        // Basic test: predicate on virtual timestamp column derived from dateadd should be pushed down
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");
            execute("insert into trades values (100, 10, '2022-01-01T00:00:00.000000Z');");
            execute("insert into trades values (150, 20, '2022-06-15T12:00:00.000000Z');");
            execute("insert into trades values (200, 30, '2023-01-01T00:00:00.000000Z');");

            // Query with dateadd -1 hour offset on timestamp
            // When ts = dateadd('h', -1, timestamp), a row with timestamp = '2023-01-01T00:00:00' has ts = '2022-12-31T23:00:00'
            // So ts in '2022' should include the row with timestamp = '2023-01-01T00:00:00'
            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('h', -1, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts in '2022'
                    """;

            // Verify the query returns the expected results
            // Row 1: timestamp='2022-01-01', ts='2021-12-31T23:00' - NOT in '2022', excluded
            // Row 2: timestamp='2022-06-15T12:00', ts='2022-06-15T11:00' - in '2022', included
            // Row 3: timestamp='2023-01-01', ts='2022-12-31T23:00' - in '2022', included
            // sizeCanBeVariable = true for virtual timestamp columns
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .sizeMayVary()
                    .returns("""
                            ts\tprice\tamount
                            2022-06-15T11:00:00.000000Z\t150.0\t20.0
                            2022-12-31T23:00:00.000000Z\t200.0\t30.0
                            """);
        });
    }

    @Test
    public void testTimestampPredicatePushdownWithDateaddOffsetDays() throws Exception {
        // Test with day offset
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");
            execute("insert into trades values (100, 10, '2022-01-05T00:00:00.000000Z');");
            execute("insert into trades values (150, 20, '2022-06-15T12:00:00.000000Z');");
            execute("insert into trades values (200, 30, '2022-12-30T00:00:00.000000Z');");

            // Query with dateadd -3 days offset
            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('d', -3, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts >= '2022-01-01' AND ts < '2022-01-03'
                    """;

            // First row: timestamp = 2022-01-05, ts = 2022-01-02 (in range)
            // Second row: timestamp = 2022-06-15, ts = 2022-06-12 (NOT in range)
            // Third row: timestamp = 2022-12-30, ts = 2022-12-27 (NOT in range)
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .sizeMayVary()
                    .returns("""
                            ts\tprice\tamount
                            2022-01-02T00:00:00.000000Z\t100.0\t10.0
                            """);
        });
    }

    @Test
    public void testTimestampPredicatePushdownWithDateaddOffsetNegative() throws Exception {
        // Test with positive offset (dateadd adds time)
        assertMemoryLeak(() -> {
            execute("create table trades (price double, amount double, timestamp timestamp) timestamp(timestamp);");
            execute("insert into trades values (100, 10, '2022-01-01T00:00:00.000000Z');");
            execute("insert into trades values (150, 20, '2022-06-15T12:00:00.000000Z');");
            execute("insert into trades values (200, 30, '2022-12-31T23:00:00.000000Z');");

            // Query with dateadd +1 hour offset on timestamp
            final String query = """
                    SELECT * FROM (
                        (SELECT dateadd('h', 1, timestamp) as ts, price, amount FROM trades)
                        timestamp (ts)
                    ) WHERE ts in '2022'
                    """;

            // First row's ts = 2022-01-01T01:00:00 (in 2022)
            // Second row's ts = 2022-06-15T13:00:00 (in 2022)
            // Third row's ts = 2023-01-01T00:00:00 (NOT in 2022)
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .sizeMayVary()
                    .returns("""
                            ts\tprice\tamount
                            2022-01-01T01:00:00.000000Z\t100.0\t10.0
                            2022-06-15T13:00:00.000000Z\t150.0\t20.0
                            """);
        });
    }

    @Test
    public void testUnaryMinusInAggregateFunction() throws Exception {
        assertMemoryLeak(() -> {
                    execute(tradesDdl);
                    assertQuery("SELECT symbol, sum(-amount) FROM trades;")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------
                                    | Id | Operation    | Table  | Workers |
                                    ----------------------------------------
                                    |  0 | Group By     |        |       1 |
                                    |  1 | └─Table Scan | trades |       1 |
                                    ----------------------------------------
                                    
                                      0 - keys: [symbol]
                                          values: [sum(-amount)]
                                    """)
                            .assertsPlan("""
                                    Async Group By workers: 1
                                      keys: [symbol]
                                      values: [sum(-amount)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                    """);
                }
        );
    }

    @Test
    public void testUnionQueryOnForMinMaxFirstLastOnAggregateTimestampColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from y union select LAST(ts) from y union select min(ts) from y  union select max(ts) from y";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Union
                              Union
                                Union
                                  Project
                                    columns: [FIRST]
                                    Aggregate
                                      keys: []
                                      values: [first(ts) AS FIRST]
                                      Limit
                                        lo: 1
                                        Scan
                                          table: y
                                          columns: [ts]
                                  Project
                                    columns: [LAST]
                                    Aggregate
                                      keys: []
                                      values: [last(ts) AS LAST]
                                      Limit
                                        lo: 1
                                        Sort
                                          keys: [ts desc]
                                          Scan
                                            table: y
                                            columns: [ts]
                                Project
                                  columns: [min]
                                  Aggregate
                                    keys: []
                                    values: [min(ts) AS min]
                                    Limit
                                      lo: 1
                                      Scan
                                        table: y
                                        columns: [ts]
                              Project
                                columns: [max]
                                Aggregate
                                  keys: []
                                  values: [max(ts) AS max]
                                  Limit
                                    lo: 1
                                    Sort
                                      keys: [ts desc]
                                      Scan
                                        table: y
                                        columns: [ts]
                            """));
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            |  Id | Operation              | Table | Workers |
                            --------------------------------------------------
                            |   0 | Group By               |       |       1 |
                            |   1 | └─Union All            |       |       1 |
                            |   2 |   ├─Union All          |       |       1 |
                            |   3 |   │ ├─Union All        |       |       1 |
                            |   4 |   │ │ ├─Group By       |       |       1 |
                            |   5 |   │ │ │ └─Limit        |       |       1 |
                            |   6 |   │ │ │   └─Table Scan | y     |       1 |
                            |   7 |   │ │ └─Group By       |       |       1 |
                            |   8 |   │ │   └─Limit        |       |       1 |
                            |   9 |   │ │     └─Table Scan | y     |       1 |
                            |  10 |   │ └─Group By         |       |       1 |
                            |  11 |   │   └─Limit          |       |       1 |
                            |  12 |   │     └─Table Scan   | y     |       1 |
                            |  13 |   └─Group By           |       |       1 |
                            |  14 |     └─Limit            |       |       1 |
                            |  15 |       └─Table Scan     | y     |       1 |
                            --------------------------------------------------
                            
                               0 - keys: [FIRST]
                                   values: []
                               4 - values: [first(ts) AS FIRST]
                               5 - limit: 1
                               7 - values: [last(ts) AS LAST]
                               8 - limit: 1
                               9 - order: ts desc
                              10 - values: [min(ts)]
                              11 - limit: 1
                              13 - values: [max(ts)]
                              14 - limit: 1
                              15 - order: ts desc
                            """)
                    .assertsPlan("""
                            Union
                                Union
                                    Union
                                        Timestamp Endpoint
                                          value: first(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: y
                                        Timestamp Endpoint
                                          value: last(ts)
                                            Limit value: 1 skip-rows: 0 take-rows: 0
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: y
                                    Timestamp Endpoint
                                      value: min(ts)
                                        Limit value: 1 skip-rows: 0 take-rows: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y
                                Timestamp Endpoint
                                  value: max(ts)
                                    Limit value: 1 skip-rows: 0 take-rows: 0
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testUnionQueryOnSingleCountDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y (x int, z int);");
            final String queryA = "select count_distinct(x) from y union select count_distinct(z) from y;";
            final String queryB = "select count(distinct x) from y union select count_distinct(z) from y;";
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(queryA)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Union
                              Project
                                columns: [count_distinct]
                                Aggregate
                                  keys: []
                                  values: [count() AS count_distinct]
                                  Aggregate
                                    keys: [x]
                                    values: []
                                    Filter
                                      predicate: null != x
                                      Scan
                                        table: y
                                        columns: [x]
                              Project
                                columns: [count_distinct]
                                Aggregate
                                  keys: []
                                  values: [count() AS count_distinct]
                                  Aggregate
                                    keys: [z]
                                    values: []
                                    Filter
                                      predicate: null != z
                                      Scan
                                        table: y
                                        columns: [z]
                            """));
            // Legacy logical-plan golden (BATCH runs extra logical rewrites)
            withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(queryB)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Union
                              Project
                                columns: [count_distinct]
                                Aggregate
                                  keys: []
                                  values: [count() AS count_distinct]
                                  Aggregate
                                    keys: [x]
                                    values: []
                                    Filter
                                      predicate: null != x
                                      Scan
                                        table: y
                                        columns: [x]
                              Project
                                columns: [count_distinct]
                                Aggregate
                                  keys: []
                                  values: [count() AS count_distinct]
                                  Aggregate
                                    keys: [z]
                                    values: []
                                    Filter
                                      predicate: null != z
                                      Scan
                                        table: y
                                        columns: [z]
                            """));
            String expectedPlan = """
                    Union
                        Count
                            Async JIT Group By workers: 1
                              keys: [x]
                              filter: x!=null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                        Count
                            Async JIT Group By workers: 1
                              keys: [z]
                              filter: z!=null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                    """;
            assertQuery(queryA)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Group By         |       |       1 |
                            |  1 | └─Union All      |       |       1 |
                            |  2 |   ├─Group By     |       |       1 |
                            |* 3 |   │ └─Table Scan | y     |       1 |
                            |  4 |   └─Group By     |       |       1 |
                            |* 5 |     └─Table Scan | y     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [count_distinct]
                                  values: []
                              2 - values: [count() AS count_distinct]
                                  keys: [x]
                              3 - filter: null != x
                              4 - values: [count() AS count_distinct]
                                  keys: [z]
                              5 - filter: null != z
                            """)
                    .assertsPlan(expectedPlan);
            assertQuery(queryB)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Group By         |       |       1 |
                            |  1 | └─Union All      |       |       1 |
                            |  2 |   ├─Group By     |       |       1 |
                            |* 3 |   │ └─Table Scan | y     |       1 |
                            |  4 |   └─Group By     |       |       1 |
                            |* 5 |     └─Table Scan | y     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [count_distinct]
                                  values: []
                              2 - values: [count() AS count_distinct]
                                  keys: [x]
                              3 - filter: null != x
                              4 - values: [count() AS count_distinct]
                                  keys: [z]
                              5 - filter: null != z
                            """)
                    .assertsPlan(expectedPlan);
        });
    }

    @Test
    public void testUnstableFilterStaysOverKeyedFillWindowAndFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE uf (s SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO uf VALUES
                        ('a', 1, '2024-01-01'),
                        ('b', 20, '2024-01-01T01'),
                        ('a', 11, '2024-01-02'),
                        ('c', 5, '2024-01-01T02'),
                        ('b', 2, '2024-01-03')
                    """);
            // An unstable conjunct keeps the filter over the keyed fill, which fills every bucket of the rows it reads,
            // the last one included, which only b reaches; rnd_int(0, 1, 0) never exceeds 1.
            assertQuery("SELECT * FROM (SELECT ts, s, sum(v) sv FROM uf SAMPLE BY 1d FILL(NULL)) WHERE s = 'a' OR rnd_int(0, 1, 0) > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Filter filter: (s='a' or 1<rnd_int(0,1,0))", "Sample By Fill")
                    .withBatchPlanContaining("└─Filter", "└─Fill", "filter: s = 'a' OR rnd_int(0, 1, 0) > 1")
                    .returns("""
                            ts\ts\tsv
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-02T00:00:00.000000Z\ta\t11.0
                            2024-01-03T00:00:00.000000Z\ta\tnull
                            """);
            // The window partitions by s, but the unstable conjunct keeps the whole filter over it.
            final String window = "SELECT * FROM (SELECT s, v, row_number() OVER (PARTITION BY s ORDER BY ts) rn FROM uf) WHERE s = 'a'";
            assertQuery(window + " AND rnd_int(1, 2, 0) > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Filter filter: (s='a' and 0<rnd_int(1,2,0))", "Window")
                    .withBatchPlanContaining("└─Filter", "└─Window", "filter: s = 'a' AND rnd_int(1, 2, 0) > 0")
                    .returns("""
                            s\tv\trn
                            a\t1.0\t1
                            a\t11.0\t2
                            """);
            assertSqlCursors(window, window + " AND rnd_int(1, 2, 0) > 0");
            // The inner filter does not merge into an unstable outer one, which runs over its rows.
            final String filtered = "SELECT * FROM (SELECT s, v, ts FROM uf WHERE v > 1) WHERE rnd_int(1, 2, 0) > 0";
            assertQuery(filtered)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Filter filter: 0<rnd_int(1,2,0)", "filter: 1<v")
                    .withBatchPlanContaining("1 - filter: rnd_int(1, 2, 0) > 0", "2 - filter: v > 1")
                    .returns("""
                            s\tv\tts
                            b\t20.0\t2024-01-01T01:00:00.000000Z
                            c\t5.0\t2024-01-01T02:00:00.000000Z
                            a\t11.0\t2024-01-02T00:00:00.000000Z
                            b\t2.0\t2024-01-03T00:00:00.000000Z
                            """);
            assertSqlCursors("SELECT s, v, ts FROM uf WHERE v > 1", filtered);
            final String overUnstable = "SELECT * FROM (SELECT s, v, ts FROM uf WHERE rnd_int(1, 2, 0) > 0) WHERE v > 1";
            assertQuery(overUnstable)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Filter filter: 1<v", "0<rnd_int(1,2,0)")
                    .withBatchPlanContaining("0 - filter: v > 1", "1 - filter: rnd_int(1, 2, 0) > 0")
                    .returns("""
                            s\tv\tts
                            b\t20.0\t2024-01-01T01:00:00.000000Z
                            c\t5.0\t2024-01-01T02:00:00.000000Z
                            a\t11.0\t2024-01-02T00:00:00.000000Z
                            b\t2.0\t2024-01-03T00:00:00.000000Z
                            """);
            assertSqlCursors("SELECT s, v, ts FROM uf WHERE v > 1", overUnstable);
            // A filter on a filled value stays over the keyed fill, which computes the values it reads.
            assertQuery("SELECT * FROM (SELECT ts, s, sum(v) sv FROM uf SAMPLE BY 1d FILL(NULL)) WHERE sv IS NULL ORDER BY ts, s")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter: sv is null", "Sample By Fill")
                    .withBatchPlanContaining("└─Filter", "└─Fill", "filter: sv IS NULL")
                    .returns("""
                            ts\ts\tsv
                            2024-01-02T00:00:00.000000Z\tb\tnull
                            2024-01-02T00:00:00.000000Z\tc\tnull
                            2024-01-03T00:00:00.000000Z\ta\tnull
                            2024-01-03T00:00:00.000000Z\tc\tnull
                            """);
        });
    }

    @Test
    public void testWhereClauseOnNestedModelWithFirstAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testWhereClauseOnNestedModelWithLastAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testWhereClauseOnNestedModelWithMaxAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(ts) AS MAX]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS MAX]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testWhereClauseOnNestedModelWithMinAggregateFunctionOnParentModel() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(ts) from (select * from y where x = 3)";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(ts) AS MIN]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [ts, x]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS MIN]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testWhereClauseWithFirstAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select FIRST(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [FIRST]
                              Aggregate
                                keys: []
                                values: [first(ts) AS FIRST]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [first(ts) AS FIRST]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: first(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testWhereClauseWithLastAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select LAST(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [LAST]
                              Aggregate
                                keys: []
                                values: [last(ts) AS LAST]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [last(ts) AS LAST]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: last(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testWhereClauseWithMaxAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MAX(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MAX]
                              Aggregate
                                keys: []
                                values: [max(ts) AS MAX]
                                Limit
                                  lo: 1
                                  Sort
                                    keys: [ts desc]
                                    Filter
                                      predicate: x = 3
                                      Scan
                                        table: y
                                        columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [max(ts) AS MAX]
                              1 - limit: 1
                              2 - filter: x = 3
                                  order: ts desc
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: max(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: y
                            """);
        });
    }

    @Test
    public void testWhereClauseWithMinAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y ( x int, ts timestamp) timestamp(ts);");
            final String query = "select MIN(ts) from y where x = 3";
            assertQuery(query)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [MIN]
                              Aggregate
                                keys: []
                                values: [min(ts) AS MIN]
                                Limit
                                  lo: 1
                                  Filter
                                    predicate: x = 3
                                    Scan
                                      table: y
                                      columns: [x, ts]
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | y     |       1 |
                            -----------------------------------------
                            
                              0 - values: [min(ts) AS MIN]
                              1 - limit: 1
                              2 - filter: x = 3
                            """)
                    .assertsPlan("""
                            Timestamp Endpoint
                              value: min(ts)
                                Async JIT Filter workers: 1
                                  limit: 1
                                  filter: x=3
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: y
                            """);
        });
    }

    @Test
    public void testWindowFunctionDeduplicationWhenNestedInExpression() throws Exception {
        // This test verifies that when a window function appears first inside an expression
        // (e.g., abs(row_number() over(...))) and then as a top-level window column
        // (e.g., row_number() over(...)), they are properly deduplicated.
        // The bug: a window function nested in an expression was not registered for
        // deduplication, so a later identical top-level window was computed twice.
        // WindowBinder owns window deduplication now.
        assertMemoryLeak(() -> {
            execute("create table t ( x int, ts timestamp) timestamp(ts);");
            execute("insert into t select x, x::timestamp from long_sequence(3)");

            // Case 1: Window function nested in expression appears BEFORE the same top-level window function
            // If deduplication works correctly, there should be only ONE window function in the plan
            String q1 = "select abs(row_number() over(order by x)), row_number() over(order by x) from t";

            assertQuery(q1)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Projection      |       |       1 |
                            |  1 | └─Cached Window |       |       1 |
                            |  2 |   └─Table Scan  | t     |       1 |
                            ------------------------------------------
                            
                              0 - columns: [abs(row_number), row_number]
                              1 - functions: [row_number()]
                                  order by: [x]
                                  frame: range between unbounded preceding and current row
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [abs(row_number),row_number]
                                CachedWindowLight
                                  orderedFunctions: [[x] => [row_number()]]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);

            // Verify the result is correct
            assertQuery(q1)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            abs\trow_number
                            1\t1
                            2\t2
                            3\t3
                            """);

            // Case 2: Same test but with partition by clause
            String q2 = "select abs(row_number() over(partition by x order by ts)), row_number() over(partition by x order by ts) from t";

            assertQuery(q2)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [abs(row_number), row_number]
                              1 - functions: [row_number()]
                                  partition by: [x]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [abs(row_number),row_number]
                                Window
                                  functions: [row_number() over (partition by [x])]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);

            // Case 3: Multiple nested window functions that are the same
            String q3 = "select abs(row_number() over(order by x)) + abs(row_number() over(order by x)), row_number() over(order by x) from t";

            assertQuery(q3)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |  1 | └─Projection      |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | t     |       1 |
                            --------------------------------------------
                            
                              0 - columns: [cse + cse AS column, row_number]
                              1 - columns: [row_number, abs(row_number) AS cse]
                              2 - functions: [row_number()]
                                  order by: [x]
                                  frame: range between unbounded preceding and current row
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [abs(row_number)+abs(row_number),row_number]
                                CachedWindowLight
                                  orderedFunctions: [[x] => [row_number()]]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testWindowJoinNotSupportGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (a int, b int, ts timestamp) timestamp(ts);");
            assertQuery("""
                     select a as a0, sum(b), ts from x window join x x1 range between 2 second preceding and 2 second following sample by 2m align to calendar time zone 'Europe/Paris'
                    """)
                    .fails(118, "SAMPLE BY cannot be used with WINDOW JOIN");

            assertQuery("""
                     select x.a, sum(x1.b), x.ts from x window join x x1 range between 2 second preceding and 2 second following group by x.a
                    """)
                    .fails(118, "GROUP BY cannot be used with WINDOW JOIN");

            assertQuery("""
                     select x.a, sum(x1.b), x.ts from x window join x x1 range between 2 second preceding and 2 second following having sum(x1.b) > 1
                    """)
                    .fails(109, "HAVING cannot be used with WINDOW JOIN");
        });
    }

    @Test
    public void testWindowRangeFrameDependOnSubqueryOrderBy() throws Exception {
        execute("create table cpu_ts ( hostname symbol, usage_system double, ts1 timestamp, ts2 timestamp) timestamp(ts1);");
        execute("insert into cpu_ts select rnd_symbol('A', 'B', 'C'), x, x::timestamp, x::timestamp + 6000000 from long_sequence(10)");
        String q1 = "SELECT * from " +
                "( " +
                "SELECT ts2, hostname, usage_system, " +
                "max(usage_system) OVER ( partition by hostname ORDER BY ts2 ASC RANGE BETWEEN 3 seconds preceding and current row ) AS max_usage_system " +
                "from ( " +
                "select * FROM cpu_ts WHERE ts2 >= '1970-01-01T00:00:00.000001Z' ORDER BY ts2)" +
                ") order by hostname, ts2 LIMIT 40;";

        assertQuery(q1)
                .noLeakCheck()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Top K              |        |       1 |
                        |  1 | └─Projection       |        |       1 |
                        |  2 |   └─Window         |        |       1 |
                        |  3 |     └─Sort         |        |       1 |
                        |* 4 |       └─Table Scan | cpu_ts |       1 |
                        ----------------------------------------------
                        
                          0 - keys: [hostname, ts2]
                              limit: 40
                          1 - columns: [ts2, hostname, usage_system, max_usage_system]
                          2 - functions: [max(usage_system) AS max_usage_system]
                              partition by: [hostname]
                              order by: [ts2]
                              frame: range between 3s preceding and current row
                          3 - keys: [ts2]
                          4 - filter: ts2 >= '1970-01-01T00:00:00.000001Z'::TIMESTAMP
                        """)
                .assertsPlan("""
                        Encode sort lo: 40
                          keys: [hostname, ts2]
                            Window
                              functions: [max(usage_system) over (partition by [hostname] range between 3000000 preceding and current row)]
                                Encode sort light
                                  keys: [ts2]
                                    Async JIT Filter workers: 1
                                      filter: ts2>=1970-01-01T00:00:00.000001Z
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                        """);
        assertQuery(q1)
                .noLeakCheck()
                .expectSize()
                .returns("""
                        ts2\thostname\tusage_system\tmax_usage_system
                        1970-01-01T00:00:06.000001Z\tA\t1.0\t1.0
                        1970-01-01T00:00:06.000002Z\tA\t2.0\t2.0
                        1970-01-01T00:00:06.000009Z\tA\t9.0\t9.0
                        1970-01-01T00:00:06.000003Z\tB\t3.0\t3.0
                        1970-01-01T00:00:06.000008Z\tB\t8.0\t8.0
                        1970-01-01T00:00:06.000010Z\tB\t10.0\t10.0
                        1970-01-01T00:00:06.000004Z\tC\t4.0\t4.0
                        1970-01-01T00:00:06.000005Z\tC\t5.0\t5.0
                        1970-01-01T00:00:06.000006Z\tC\t6.0\t6.0
                        1970-01-01T00:00:06.000007Z\tC\t7.0\t7.0
                        """);

        String q2 = "SELECT ts2, hostname, usage_system, " +
                "max(usage_system) OVER ( partition by hostname ORDER BY ts2 ASC RANGE BETWEEN 3 seconds preceding and current row ) AS max_usage_system " +
                "from ( " +
                "select * FROM cpu_ts WHERE ts2 >= '1970-01-01T00:00:00.000001Z' ORDER BY ts2)";
        assertQuery(q2)
                .noLeakCheck()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Projection       |        |       1 |
                        |  1 | └─Window         |        |       1 |
                        |  2 |   └─Sort         |        |       1 |
                        |* 3 |     └─Table Scan | cpu_ts |       1 |
                        --------------------------------------------
                        
                          0 - columns: [ts2, hostname, usage_system, max_usage_system]
                          1 - functions: [max(usage_system) AS max_usage_system]
                              partition by: [hostname]
                              order by: [ts2]
                              frame: range between 3s preceding and current row
                          2 - keys: [ts2]
                          3 - filter: ts2 >= '1970-01-01T00:00:00.000001Z'::TIMESTAMP
                        
                        Note
                          - output ordered by ts2
                        """)
                .assertsPlan("""
                        Window
                          functions: [max(usage_system) over (partition by [hostname] range between 3000000 preceding and current row)]
                            Encode sort light
                              keys: [ts2]
                                Async JIT Filter workers: 1
                                  filter: ts2>=1970-01-01T00:00:00.000001Z
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: cpu_ts
                        """);
        assertQuery(q2)
                .noLeakCheck()
                .noRandomAccess()
                .timestamp("ts2")
                .returns("""
                        ts2\thostname\tusage_system\tmax_usage_system
                        1970-01-01T00:00:06.000001Z\tA\t1.0\t1.0
                        1970-01-01T00:00:06.000002Z\tA\t2.0\t2.0
                        1970-01-01T00:00:06.000003Z\tB\t3.0\t3.0
                        1970-01-01T00:00:06.000004Z\tC\t4.0\t4.0
                        1970-01-01T00:00:06.000005Z\tC\t5.0\t5.0
                        1970-01-01T00:00:06.000006Z\tC\t6.0\t6.0
                        1970-01-01T00:00:06.000007Z\tC\t7.0\t7.0
                        1970-01-01T00:00:06.000008Z\tB\t8.0\t8.0
                        1970-01-01T00:00:06.000009Z\tA\t9.0\t9.0
                        1970-01-01T00:00:06.000010Z\tB\t10.0\t10.0
                        """);

        String q3 = "SELECT * FROM (" +
                "SELECT ts1, hostname, usage_system, " +
                "max(usage_system) OVER ( partition by hostname ORDER BY ts1 ASC RANGE BETWEEN 3 seconds preceding and current row ) AS max_usage_system " +
                "from cpu_ts order by ts1)" +
                "order by ts1 desc";
        assertQuery(q3)
                .noLeakCheck()
                .withBatchPlan("""
                        --------------------------------------------
                        | Id | Operation        | Table  | Workers |
                        --------------------------------------------
                        |  0 | Sort             |        |       1 |
                        |  1 | └─Projection     |        |       1 |
                        |  2 |   └─Window       |        |       1 |
                        |  3 |     └─Table Scan | cpu_ts |       1 |
                        --------------------------------------------
                        
                          0 - keys: [ts1 desc]
                          1 - columns: [ts1, hostname, usage_system, max_usage_system]
                          2 - functions: [max(usage_system) AS max_usage_system]
                              partition by: [hostname]
                              order by: [ts1]
                              frame: range between 3s preceding and current row
                        
                        Note
                          - output ordered by ts1 desc
                        """)
                .assertsPlan("""
                        Encode sort
                          keys: [ts1 desc]
                            Window
                              functions: [max(usage_system) over (partition by [hostname] range between 3000000 preceding and current row)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: cpu_ts
                        """);
        assertQuery(q3)
                .noLeakCheck()
                .expectSize()
                .timestampDesc("ts1")
                .expectSize()
                .returns("""
                        ts1\thostname\tusage_system\tmax_usage_system
                        1970-01-01T00:00:00.000010Z\tB\t10.0\t10.0
                        1970-01-01T00:00:00.000009Z\tA\t9.0\t9.0
                        1970-01-01T00:00:00.000008Z\tB\t8.0\t8.0
                        1970-01-01T00:00:00.000007Z\tC\t7.0\t7.0
                        1970-01-01T00:00:00.000006Z\tC\t6.0\t6.0
                        1970-01-01T00:00:00.000005Z\tC\t5.0\t5.0
                        1970-01-01T00:00:00.000004Z\tC\t4.0\t4.0
                        1970-01-01T00:00:00.000003Z\tB\t3.0\t3.0
                        1970-01-01T00:00:00.000002Z\tA\t2.0\t2.0
                        1970-01-01T00:00:00.000001Z\tA\t1.0\t1.0
                        """);

        String q4 = "SELECT * FROM (" +
                "SELECT ts1, hostname, usage_system, " +
                "first_value(usage_system) OVER ( partition by hostname) AS first_usage_system " +
                "from cpu_ts order by ts2)" +
                "order by ts1 desc";
        assertQuery(q4)
                .noLeakCheck()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Sort               |        |       1 |
                        |  1 | └─Projection       |        |       1 |
                        |  2 |   └─Sort           |        |       1 |
                        |  3 |     └─Window       |        |       1 |
                        |  4 |       └─Table Scan | cpu_ts |       1 |
                        ----------------------------------------------
                        
                          0 - keys: [ts1 desc]
                          1 - columns: [ts1, hostname, usage_system, first_usage_system]
                          2 - keys: [ts2]
                          3 - functions: [first_value(usage_system) AS first_usage_system]
                              partition by: [hostname]
                              frame: range between unbounded preceding and current row
                        
                        Note
                          - output ordered by ts1 desc
                        """)
                .assertsPlan("""
                        Encode sort light
                          keys: [ts1 desc]
                            SelectedRecord
                                Encode sort
                                  keys: [ts2]
                                    Window
                                      functions: [first_value(usage_system) over (partition by [hostname])]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                        """);
        assertQuery(q4)
                .noLeakCheck()
                .timestampDesc("ts1")
                .expectSize()
                .returns("""
                        ts1\thostname\tusage_system\tfirst_usage_system
                        1970-01-01T00:00:00.000010Z\tB\t10.0\t3.0
                        1970-01-01T00:00:00.000009Z\tA\t9.0\t1.0
                        1970-01-01T00:00:00.000008Z\tB\t8.0\t3.0
                        1970-01-01T00:00:00.000007Z\tC\t7.0\t4.0
                        1970-01-01T00:00:00.000006Z\tC\t6.0\t4.0
                        1970-01-01T00:00:00.000005Z\tC\t5.0\t4.0
                        1970-01-01T00:00:00.000004Z\tC\t4.0\t4.0
                        1970-01-01T00:00:00.000003Z\tB\t3.0\t3.0
                        1970-01-01T00:00:00.000002Z\tA\t2.0\t1.0
                        1970-01-01T00:00:00.000001Z\tA\t1.0\t1.0
                        """);

        String q5 = "SELECT * from " +
                "( " +
                "SELECT ts2, hostname, usage_system, " +
                "max(usage_system) OVER ( partition by hostname ORDER BY ts2 ASC RANGE BETWEEN 3 seconds preceding and current row ) AS max_usage_system " +
                "from ( " +
                "select * FROM cpu_ts WHERE ts2 >= '1970-01-01T00:00:00.000001Z' ORDER BY ts2)" +
                ") order by ts2, hostname LIMIT 40;";

        assertQuery(q5)
                .noLeakCheck()
                .withBatchPlan("""
                        ----------------------------------------------
                        | Id | Operation          | Table  | Workers |
                        ----------------------------------------------
                        |  0 | Top K              |        |       1 |
                        |  1 | └─Projection       |        |       1 |
                        |  2 |   └─Window         |        |       1 |
                        |  3 |     └─Sort         |        |       1 |
                        |* 4 |       └─Table Scan | cpu_ts |       1 |
                        ----------------------------------------------
                        
                          0 - keys: [ts2, hostname]
                              limit: 40
                          1 - columns: [ts2, hostname, usage_system, max_usage_system]
                          2 - functions: [max(usage_system) AS max_usage_system]
                              partition by: [hostname]
                              order by: [ts2]
                              frame: range between 3s preceding and current row
                          3 - keys: [ts2]
                          4 - filter: ts2 >= '1970-01-01T00:00:00.000001Z'::TIMESTAMP
                        
                        Note
                          - output ordered by ts2
                        """)
                .assertsPlan("""
                        Encode sort lo: 40 partiallySorted: true
                          keys: [ts2, hostname]
                            Window
                              functions: [max(usage_system) over (partition by [hostname] range between 3000000 preceding and current row)]
                                Encode sort light
                                  keys: [ts2]
                                    Async JIT Filter workers: 1
                                      filter: ts2>=1970-01-01T00:00:00.000001Z
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: cpu_ts
                        """);
        assertQuery(q5)
                .noLeakCheck()
                .timestamp("ts2")
                .expectSize()
                .returns("""
                        ts2\thostname\tusage_system\tmax_usage_system
                        1970-01-01T00:00:06.000001Z\tA\t1.0\t1.0
                        1970-01-01T00:00:06.000002Z\tA\t2.0\t2.0
                        1970-01-01T00:00:06.000003Z\tB\t3.0\t3.0
                        1970-01-01T00:00:06.000004Z\tC\t4.0\t4.0
                        1970-01-01T00:00:06.000005Z\tC\t5.0\t5.0
                        1970-01-01T00:00:06.000006Z\tC\t6.0\t6.0
                        1970-01-01T00:00:06.000007Z\tC\t7.0\t7.0
                        1970-01-01T00:00:06.000008Z\tB\t8.0\t8.0
                        1970-01-01T00:00:06.000009Z\tA\t9.0\t9.0
                        1970-01-01T00:00:06.000010Z\tB\t10.0\t10.0
                        """);

        String q6 = "SELECT * FROM (" +
                "SELECT ts1, hostname, usage_system, " +
                "row_number() OVER (partition by hostname order by ts1 desc RANGE BETWEEN 3 seconds preceding and current row), " +
                "rank() OVER (partition by hostname order by ts1 desc RANGE BETWEEN 3 seconds preceding and current row), " +
                "lead(usage_system) OVER (partition by hostname order by ts1 desc RANGE BETWEEN 3 seconds preceding and current row), " +
                "lag(usage_system) OVER (partition by hostname order by ts1 desc RANGE BETWEEN 3 seconds preceding and current row), " +
                "dense_rank() OVER (partition by hostname order by ts1 desc RANGE BETWEEN 3 seconds preceding and current row) " +
                "from (select * from cpu_ts order by ts1 desc))" +
                "order by ts1 desc";
        assertQuery(q6)
                .noLeakCheck()
                .withBatchPlan("""
                        -------------------------------------------
                        | Id | Operation       | Table  | Workers |
                        -------------------------------------------
                        |  0 | Projection      |        |       1 |
                        |  1 | └─Cached Window |        |       1 |
                        |  2 |   └─Table Scan  | cpu_ts |       1 |
                        -------------------------------------------
                        
                          0 - columns: [ts1, hostname, usage_system, row_number, rank, lead, lag, dense_rank]
                          1 - functions: [row_number(), rank(), lead(usage_system), lag(usage_system), dense_rank()]
                              partition by: [hostname]
                              order by: [ts1 desc]
                              frame: range between 3s preceding and current row
                          2 - order: ts1 desc
                        
                        Note
                          - output ordered by ts1 desc
                        """)
                .assertsPlan("""
                        CachedWindowLight
                          unorderedFunctions: [row_number() over (partition by [hostname]),rank() over (partition by [hostname]),lead(usage_system, 1, NULL) over (partition by [hostname]),lag(usage_system, 1, NULL) over (partition by [hostname]),dense_rank() over (partition by [hostname])]
                            PageFrame
                                Row backward scan
                                Frame backward scan on: cpu_ts
                        """);
        assertQuery(q6)
                .noLeakCheck()
                .timestampDesc("ts1")
                .expectSize()
                .returns("""
                        ts1\thostname\tusage_system\trow_number\trank\tlead\tlag\tdense_rank
                        1970-01-01T00:00:00.000010Z\tB\t10.0\t1\t1\t8.0\tnull\t1
                        1970-01-01T00:00:00.000009Z\tA\t9.0\t1\t1\t2.0\tnull\t1
                        1970-01-01T00:00:00.000008Z\tB\t8.0\t2\t2\t3.0\t10.0\t2
                        1970-01-01T00:00:00.000007Z\tC\t7.0\t1\t1\t6.0\tnull\t1
                        1970-01-01T00:00:00.000006Z\tC\t6.0\t2\t2\t5.0\t7.0\t2
                        1970-01-01T00:00:00.000005Z\tC\t5.0\t3\t3\t4.0\t6.0\t3
                        1970-01-01T00:00:00.000004Z\tC\t4.0\t4\t4\tnull\t5.0\t4
                        1970-01-01T00:00:00.000003Z\tB\t3.0\t3\t3\tnull\t8.0\t3
                        1970-01-01T00:00:00.000002Z\tA\t2.0\t2\t2\t1.0\t9.0\t2
                        1970-01-01T00:00:00.000001Z\tA\t1.0\t3\t3\tnull\t2.0\t3
                        """);
    }

    // The code generator widens DECIMAL with an array to VARCHAR, but has no cast from DECIMAL to VARCHAR: the query
    // fails an assertion, or a NullPointerException without assertions. That is not the type the optimiser reads.
    private static boolean isDecimalWithArray(String[] types, int... operands) {
        boolean hasDecimal = false;
        boolean hasArray = false;
        for (int operand : operands) {
            hasDecimal |= types[operand].startsWith("DECIMAL");
            hasArray |= types[operand].endsWith("[]");
        }
        return hasDecimal && hasArray;
    }

    // Three nested set operations of the operation over the tables t<bottom>, t<middle> and t<top> of the types:
    // the first operand of the bottom level casts k to x and computes y with a CASE over k that compares c with the
    // operand, and the first operands of the middle and the top level compute x and y with a CASE over c, x and y
    // of the level below. The later operand of the bottom level reads t<middle>, those of the middle and the top
    // level read t<top>. The cast is in parentheses, as the parser reads the alias after a GEOHASH type as part
    // of the type.
    private static String nestedComputedSetOperation(String[] types, String operation, int bottom, int middle, int top, String operand) {
        final String bottomLevel = "SELECT (k::" + types[bottom] + ") AS x, CASE WHEN c > " + operand + " THEN k ELSE k END AS y, c FROM t" + bottom
                + ' ' + operation + " SELECT k, k, c FROM t" + middle;
        final String middleLevel = "SELECT CASE WHEN c > 0 THEN x ELSE y END AS x, CASE WHEN c > 0 THEN y ELSE x END AS y, c FROM ("
                + bottomLevel + ") " + operation + " SELECT k, k, c FROM t" + top;
        return "SELECT CASE WHEN c > 0 THEN x ELSE y END AS x, CASE WHEN c > 0 THEN y ELSE x END AS y, c FROM ("
                + middleLevel + ") " + operation + " SELECT k, k, c FROM t" + top;
    }

    // depth levels of UNION ALL over the table, whose columns a, b, c, e and k are INT, and ts TIMESTAMP when
    // hasTimestamp. The first operand of each level computes a, b, c and e from a, b, c and e of the level below.
    private static String nestedComputedUnion(int depth, String table, boolean hasTimestamp) {
        if (depth == 0) {
            return table;
        }
        return "SELECT a+b+c+e AS a, a-b+c-e AS b, a+b-c-e AS c, a-b-c+e AS e, k" + (hasTimestamp ? ", ts" : "")
                + " FROM (" + nestedComputedUnion(depth - 1, table, hasTimestamp) + ") UNION ALL SELECT 1, 2, 3, 4, 5"
                + (hasTimestamp ? ", '2020-01-01'::TIMESTAMP" : "") + " FROM long_sequence(1)";
    }

    // A UNION ALL whose first operand computes k from x of a UNION ALL of innerCount constants, and whose later
    // outerCount operands are constants
    private static String wideComputedUnion(int innerCount, int outerCount) {
        final StringBuilder sb = new StringBuilder("SELECT x + 0 AS k FROM (SELECT 1 AS x FROM long_sequence(1)");
        for (int i = 2; i <= innerCount; i++) {
            sb.append(" UNION ALL SELECT ").append(i).append(" FROM long_sequence(1)");
        }
        sb.append(')');
        for (int i = 1; i <= outerCount; i++) {
            sb.append(" UNION ALL SELECT ").append(i).append(" FROM long_sequence(1)");
        }
        return sb.toString();
    }

    // Asserts the optimised logical plan of a query that counts the rows a filtered SELECT keeps, and the count.
    private void assertOneColumnScan(String query, String expectedPlan, long expectedCount) throws Exception {
        // Legacy logical-plan golden (BATCH runs extra logical rewrites)
        withQueryEngine(QueryEngine.LEGACY, () -> assertQuery(query).noLeakCheck().assertsLogicalPlan(expectedPlan));
        assertQuery(query)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + expectedCount + "\n");
    }

    private void testRewriteTrivialExpressions(boolean aliasExpressionsEnabled) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, String.valueOf(aliasExpressionsEnabled));
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE hits (
                                ClientIP ipv4,
                                EventTime timestamp
                            ) TIMESTAMP(EventTime) PARTITION BY DAY;"""
            );
            execute("INSERT INTO hits VALUES('198.162.0.11', '2021-01-01T12:34:00');");
            execute("INSERT INTO hits VALUES('198.162.0.12', '2021-01-01T12:35:00');");

            final String query = "SELECT ClientIP, clientip - 1, ClientIP - 2, -3 + Clientip cip3, count(*) AS c " +
                    "FROM hits " +
                    "GROUP BY ClientIP, clientip - 1, clientIP - 2, -3 + Clientip " +
                    "ORDER BY c DESC " +
                    "LIMIT 10;";

            final String batchColumns = aliasExpressionsEnabled
                    ? "[ClientIP, ClientIP - 1 AS clientip - 1, ClientIP - 2 AS ClientIP - 2, -3 + ClientIP AS cip3, c]"
                    : "[ClientIP, ClientIP - 1 AS column, ClientIP - 2 AS column1, -3 + ClientIP AS cip3, c]";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Top K        |       |       1 |
                            |  2 |   └─Table Scan | hits  |       1 |
                            -----------------------------------------
                            
                              0 - columns: %s
                              1 - keys: [c desc]
                                  limit: 10
                                  keys: [ClientIP]
                            
                            Note
                              - operation 1 fuses partition merge into top-N
                            """.formatted(batchColumns))
                    .assertsPlan("""
                            VirtualRecord
                              functions: [ClientIP,ClientIP-1,ClientIP-2,-3+ClientIP,c]
                                Long Top K lo: 10
                                  keys: [c desc]
                                    Async Group By workers: 1
                                      keys: [ClientIP]
                                      values: [count(*)]
                                      filter: null
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: hits
                            """);

            final String expectedColumns = aliasExpressionsEnabled
                    ? "ClientIP\tclientip - 1\tClientIP - 2\tcip3\tc\n"
                    : "ClientIP\tcolumn\tcolumn1\tcip3\tc\n";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedColumns +
                            "198.162.0.11\t198.162.0.10\t198.162.0.9\t198.162.0.8\t1\n" +
                            "198.162.0.12\t198.162.0.11\t198.162.0.10\t198.162.0.9\t1\n");
        });
    }
}
