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

import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.assertDifferential;
import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.plan;

/**
 * Covers RIGHT JOIN aggregates whose WHERE clause filters t0, the table before the join, which the
 * join NULL-extends. A conjunct that rejects NULL makes the join INNER, and filters the scan of t0.
 * The fused hash join GROUP BY reads the page frames of t0 and runs that filter on the workers, also
 * where an index on t0.sym could select the rows, unless the index leaves the ordinary plan few of
 * the rows of both tables. A conjunct that may accept NULL stays after the join.
 * <p>
 * t0 RIGHT JOIN t2 ON t2.k = t0.k returns these rows, which the expected results count:
 * <pre>
 * t0.k  t0.sym  t0.v  t2.k  t2.w
 * 1     a       10    1     100
 * 1     a       10    1     101
 * 2     b       20    2     200
 * 3     a       30    3     300
 * 4     null    40    4     400
 * null  null    null  6     600
 * null  null    null  null  700
 * </pre>
 * t0 holds 5 rows and t2 holds 7, so the fused plan qualifies: a RIGHT join builds t0 only when
 * t0 holds no more rows than t2.
 */
public class HashJoinGroupByScanFilterCopyTest extends AbstractCairoTest {
    // The plan of a query whose WHERE clause rejects NULL: the build filters the page frames of t0.
    private static final String FUSED_COUNT_PLAN = """
            Async Hash Join Group By workers: 4
              logicalJoinType: inner
              physicalJoinType: inner
              inputSwapped: true
              condition: t2.k=t0.k
              buildStrategy: shared
              aggregation: scalar
              countStrategy: per key
              values: [count(*)]
              buildJitFilter: %s
                Probe
                    PageFrame
                        Row forward scan
                        Frame forward scan on: t2
                Build
                    PageFrame
                        Row forward scan
                        Frame forward scan on: t0
            """;
    private static final String[] INDEX_KINDS = {
            "INDEX",
            "INDEX TYPE POSTING",
            "INDEX TYPE POSTING DELTA",
            "INDEX TYPE POSTING EF",
            "INDEX TYPE POSTING INCLUDE (k, v)"
    };
    // The plan of a query whose WHERE clause may accept NULL, which only the bind value decides: the build reads
    // t0 by a copy of the clause unless the clause accepts the NULL row.
    private static final String OUTER_COUNT_PLAN = """
            Async Hash Join Group By workers: 4
              logicalJoinType: right outer
              physicalJoinType: left outer
              inputSwapped: true
              condition: t2.k=t0.k
              buildStrategy: shared
              buildPayload: copied when the probe is large enough
              aggregation: scalar
              values: [count(*)]
              postJoinFilter: %s
              buildFilter: %s
                Probe
                    PageFrame
                        Row forward scan
                        Frame forward scan on: t2
                Build
                    PageFrame
                        Row forward scan
                        Frame forward scan on: t0
            """;
    private static final String RIGHT_JOIN = " FROM t0 RIGHT JOIN t2 ON t2.k = t0.k";
    private static final String T0_ROWS = """
            (1, 'a', 10, '2024-01-01T00:00'), (2, 'b', 20, '2024-01-01T01:00'), (3, 'a', 30, '2024-01-02T00:00'),
            (4, null, 40, '2024-01-02T01:00'), (5, 'c', 50, '2024-01-03T00:00')""";
    private static final int WORKER_COUNT = 4;
    private static final String INCONVERTIBLE_ABC = "inconvertible value: `abc` [STRING -> TIMESTAMP]";

    // t0.sym = $1 does not reject NULL, as NULL = NULL holds, while t0.v > 15 does and makes the join
    // INNER. A NULL value then matches the row of t0 whose sym is NULL.
    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                final String sql = "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = $1 AND t0.v > 15";
                bindVariableService.clear();
                bindVariableService.setStr(0, "a");
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Group By         |       |       1 |
                                |* 1 | └─Hash Join      |       |       1 |
                                |  2 |   ├─Table Scan   | t2    |       1 |
                                |  3 |   └─Hash Build   |       |       1 |
                                |* 4 |     └─Frame Scan | t0    |       1 |
                                -------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - condition: t0.k = t2.k
                                  4 - key filter: sym = $1
                                      filter: t0.v > 15
                                      selectivity: at least 1 of 2 sampled rows, threshold 1/4
                                
                                Note
                                  - operation 3 counts matches per key
                                """)
                        .assertsPlan(FUSED_COUNT_PLAN.formatted("(sym=$0::string and 15<v)"));
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("a", "count\n1\n", s -> s.setStr(0, "a")),
                                BindVarTuple.ok("b", "count\n1\n", s -> s.setStr(0, "b")),
                                BindVarTuple.ok("NULL", "count\n1\n", s -> s.setStr(0, null)),
                                BindVarTuple.ok("absent", "count\n0\n", s -> s.setStr(0, "z")),
                                BindVarTuple.ok("a again", "count\n1\n", s -> s.setStr(0, "a"))
                        ));

                // A bare bind equality leaves the join outer and runs after it, and filters the build unless the
                // bind value is NULL.
                final String eqIntSql = "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.v = $1";
                bindVariableService.clear();
                bindVariableService.setInt(0, 10);
                assertQuery(eqIntSql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------------------
                                | Id | Operation                | Table | Workers |
                                ---------------------------------------------------
                                |  0 | Group By                 |       |       1 |
                                |* 1 | └─Filter                 |       |       1 |
                                |* 2 |   └─Hash Right Join      |       |       1 |
                                |* 3 |     ├─Conditional Filter |       |       1 |
                                |* 4 |     │ ├─Table Scan       | t0    |       1 |
                                |  5 |     │ └─Table Scan       | t0    |       1 |
                                |  6 |     └─Hash Build         |       |       1 |
                                |  7 |       └─Table Scan       | t2    |       1 |
                                ---------------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - filter: t0.v = $1
                                  2 - condition: t0.k = t2.k
                                  3 - guard: null = $1
                                  4 - filter: v = $1
                                """)
                        .assertsPlan(OUTER_COUNT_PLAN.formatted("t0.v=$0::int", "(v=$0::int unless null=$0::int)"));
                assertQuery(eqIntSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("10", "count\n2\n", s -> s.setInt(0, 10)),
                                BindVarTuple.ok("NULL", "count\n2\n", s -> s.setInt(0, Numbers.INT_NULL)),
                                BindVarTuple.ok("30", "count\n1\n", s -> s.setInt(0, 30))
                        ));

                final String eqSymSql = "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = $1";
                bindVariableService.clear();
                bindVariableService.setStr(0, "a");
                assertQuery(eqSymSql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------------------
                                | Id | Operation                | Table | Workers |
                                ---------------------------------------------------
                                |  0 | Group By                 |       |       1 |
                                |* 1 | └─Filter                 |       |       1 |
                                |* 2 |   └─Hash Right Join      |       |       1 |
                                |* 3 |     ├─Conditional Filter |       |       1 |
                                |* 4 |     │ ├─Frame Scan       | t0    |       1 |
                                |  5 |     │ └─Table Scan       | t0    |       1 |
                                |  6 |     └─Hash Build         |       |       1 |
                                |  7 |       └─Table Scan       | t2    |       1 |
                                ---------------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - filter: t0.sym = $1
                                  2 - condition: t0.k = t2.k
                                  3 - guard: null::symbol = $1
                                  4 - filter: sym = $1
                                      selectivity: at least 1 of 2 sampled rows, threshold 1/4
                                """)
                        .assertsPlan(OUTER_COUNT_PLAN.formatted("t0.sym=$0::string", "(sym=$0::string unless null::symbol=$0::string)"));
                assertQuery(eqSymSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("a", "count\n3\n", s -> s.setStr(0, "a")),
                                BindVarTuple.ok("NULL", "count\n3\n", s -> s.setStr(0, null)),
                                BindVarTuple.ok("b", "count\n1\n", s -> s.setStr(0, "b"))
                        ));

                // Pure conditional timestamp interval exposes materialized page frames, so the fused
                // build keeps Conditional Filter with Interval forward scan on t0!
                final String rangeSql = "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.ts >= $1 AND t0.ts <= $2";
                bindVariableService.clear();
                bindVariableService.setStr(0, "2024-01-01T00:00");
                bindVariableService.setStr(1, "2024-01-02T00:00");
                assertQuery(rangeSql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlanContaining("Group By", "Hash Right Join", "Conditional Filter", "Interval Scan")
                        .assertsPlanContaining(
                                "Async Hash Join Group By",
                                "Conditional Filter",
                                "Interval forward scan on: t0"
                        );
                assertQuery(rangeSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("both", "count\n4\n", s -> {
                                    s.setStr(0, "2024-01-01T00:00");
                                    s.setStr(1, "2024-01-02T00:00");
                                }),
                                BindVarTuple.ok("both NULL", "count\n2\n", s -> {
                                    s.setStr(0, null);
                                    s.setStr(1, null);
                                }),
                                BindVarTuple.ok("lo NULL", "count\n0\n", s -> {
                                    s.setStr(0, null);
                                    s.setStr(1, "2024-01-02T00:00");
                                }),
                                BindVarTuple.ok("hi NULL", "count\n0\n", s -> {
                                    s.setStr(0, "2024-01-01T00:00");
                                    s.setStr(1, null);
                                }),
                                BindVarTuple.ok("both again", "count\n4\n", s -> {
                                    s.setStr(0, "2024-01-01T00:00");
                                    s.setStr(1, "2024-01-02T00:00");
                                })
                        ));
            }
        });
    }

    // A range on bind variables that the intervals of the designated timestamp implement whole splits the build into an
    // interval scan and a whole scan, and the fused operator reads the page frames of the scan the guard picks: the
    // interval scan, the whole scan when the range accepts the NULL row, or when the guard fails to convert a bound,
    // whose post-join filter then fails as the ordinary plan's does. An ON condition on the build leaves the split, and
    // a LEFT JOIN builds its split slave.
    @Test
    public void testGuardedIntervalBuildReadsPickedPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL");
            try (SqlExecutionContextImpl context = fusedContext()) {
                final String sql = "SELECT count(*), sum(t2.w), sum(t0.v)" + RIGHT_JOIN + " WHERE t0.ts >= $1 AND t0.ts <= $2";
                bindVariableService.clear();
                setRange(bindVariableService, "2024-01-01T00:00", "2024-01-02T00:00");
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------------------
                                | Id | Operation                | Table | Workers |
                                ---------------------------------------------------
                                |  0 | Group By                 |       |       1 |
                                |* 1 | └─Filter                 |       |       1 |
                                |* 2 |   └─Hash Right Join      |       |       1 |
                                |* 3 |     ├─Conditional Filter |       |       1 |
                                |* 4 |     │ ├─Interval Scan    | t0    |       1 |
                                |  5 |     │ └─Table Scan       | t0    |       1 |
                                |  6 |     └─Hash Build         |       |       1 |
                                |  7 |       └─Table Scan       | t2    |       1 |
                                ---------------------------------------------------
                                
                                  0 - values: [count(), sum(t2.w), sum(t0.v) AS sum1]
                                  1 - filter: t0.ts >= timestamp_text_ceil($1, TIMESTAMP) AND t0.ts <= timestamp_text_floor($2, TIMESTAMP)
                                  2 - condition: t0.k = t2.k
                                  3 - guard: null::TIMESTAMP >= timestamp_text_ceil($1, TIMESTAMP) AND null::TIMESTAMP <= timestamp_text_floor($2, TIMESTAMP)
                                  4 - intervals: ts >= timestamp_text_ceil($1, TIMESTAMP) AND ts <= timestamp_text_floor($2, TIMESTAMP)
                                """)
                        .assertsPlan(guardedIntervalPlan("[count(*),sum(t2.w),sum(t0.v)]", null));
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("interval", "count\tsum\tsum1\n4\t701\t70\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")),
                                BindVarTuple.ok("later interval", "count\tsum\tsum1\n3\t900\t90\n", s -> setRange(s, "2024-01-01T01:00", "2024-01-02T01:00")),
                                BindVarTuple.ok("both NULL", "count\tsum\tsum1\n2\t1300\tnull\n", s -> setRange(s, null, null)),
                                BindVarTuple.ok("lo NULL", "count\tsum\tsum1\n0\tnull\tnull\n", s -> setRange(s, null, "2024-01-02T00:00")),
                                BindVarTuple.fails("unparseable lo", INCONVERTIBLE_ABC, s -> setRange(s, "abc", "2024-01-02T00:00")),
                                BindVarTuple.ok("interval again", "count\tsum\tsum1\n4\t701\t70\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00"))
                        ));
                assertRangeMatchesOrdinaryPlan(sql, context);

                // t0.v > 15 drops the rows of t0 with k = 1 from the join, so the rows of t2 with k = 1 come out NULL-extended.
                final String onSql = "SELECT count(*) FROM t0 RIGHT JOIN t2 ON t2.k = t0.k AND t0.v > 15 WHERE t0.ts >= $1 AND t0.ts <= $2";
                bindVariableService.clear();
                setRange(bindVariableService, "2024-01-01T00:00", "2024-01-02T00:00");
                assertQuery(onSql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------------------
                                | Id | Operation                | Table | Workers |
                                ---------------------------------------------------
                                |  0 | Group By                 |       |       1 |
                                |* 1 | └─Filter                 |       |       1 |
                                |* 2 |   └─Hash Right Join      |       |       1 |
                                |* 3 |     ├─Conditional Filter |       |       1 |
                                |* 4 |     │ ├─Interval Scan    | t0    |       1 |
                                |* 5 |     │ └─Table Scan       | t0    |       1 |
                                |  6 |     └─Hash Build         |       |       1 |
                                |  7 |       └─Table Scan       | t2    |       1 |
                                ---------------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - filter: t0.ts >= timestamp_text_ceil($1, TIMESTAMP) AND t0.ts <= timestamp_text_floor($2, TIMESTAMP)
                                  2 - condition: t0.k = t2.k
                                  3 - guard: null::TIMESTAMP >= timestamp_text_ceil($1, TIMESTAMP) AND null::TIMESTAMP <= timestamp_text_floor($2, TIMESTAMP)
                                  4 - intervals: ts >= timestamp_text_ceil($1, TIMESTAMP) AND ts <= timestamp_text_floor($2, TIMESTAMP)
                                      filter: v > 15
                                  5 - filter: t0.v > 15
                                """)
                        .assertsPlan(guardedIntervalPlan("[count(*)]", "15<v"));
                assertQuery(onSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("interval", "count\n2\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")),
                                BindVarTuple.ok("later interval", "count\n3\n", s -> setRange(s, "2024-01-01T01:00", "2024-01-02T01:00")),
                                BindVarTuple.ok("both NULL", "count\n4\n", s -> setRange(s, null, null)),
                                BindVarTuple.ok("hi NULL", "count\n0\n", s -> setRange(s, "2024-01-01T00:00", null)),
                                BindVarTuple.fails("unparseable hi", INCONVERTIBLE_ABC, s -> setRange(s, "2024-01-01T00:00", "abc"))
                        ));
                assertRangeMatchesOrdinaryPlan(onSql, context);

                final String leftSql = "SELECT count(*) FROM t2 LEFT JOIN t0 ON t0.k = t2.k WHERE t0.ts >= $1 AND t0.ts <= $2";
                bindVariableService.clear();
                setRange(bindVariableService, "2024-01-01T00:00", "2024-01-02T00:00");
                assertQuery(leftSql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlanContaining("Group By", "Hash Left Join", "Conditional Filter", "Interval Scan")
                        .assertsPlanContaining("Async Hash Join Group By", "Conditional Filter", "Interval forward scan on: t0");
                assertQuery(leftSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("interval", "count\n4\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")),
                                BindVarTuple.ok("both NULL", "count\n2\n", s -> setRange(s, null, null)),
                                BindVarTuple.ok("later interval", "count\n3\n", s -> setRange(s, "2024-01-01T01:00", "2024-01-02T01:00"))
                        ));
                assertRangeMatchesOrdinaryPlan(leftSql, context);
            }
        });
    }

    // A range the intervals leave a residual of, and a range over a table without a designated timestamp, keep the build
    // on the page frames of one scan, which runs the guarded filter on each row.
    @Test
    public void testGuardedFilterBeyondIntervalsKeepsOneScan() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL");
            try (SqlExecutionContextImpl context = fusedContext()) {
                final String residualSql = "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.ts >= $1 AND t0.v <= $2";
                bindVariableService.clear();
                bindVariableService.setStr(0, "2024-01-01T00:00");
                bindVariableService.setInt(1, 30);
                assertQuery(residualSql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------------------
                                | Id | Operation                | Table | Workers |
                                ---------------------------------------------------
                                |  0 | Group By                 |       |       1 |
                                |* 1 | └─Filter                 |       |       1 |
                                |* 2 |   └─Hash Right Join      |       |       1 |
                                |* 3 |     ├─Conditional Filter |       |       1 |
                                |* 4 |     │ ├─Interval Scan    | t0    |       1 |
                                |  5 |     │ └─Table Scan       | t0    |       1 |
                                |  6 |     └─Hash Build         |       |       1 |
                                |  7 |       └─Table Scan       | t2    |       1 |
                                ---------------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - filter: t0.ts >= timestamp_text_ceil($1, TIMESTAMP) AND t0.v <= $2
                                  2 - condition: t0.k = t2.k
                                  3 - guard: null::TIMESTAMP >= timestamp_text_ceil($1, TIMESTAMP) AND null <= $2
                                  4 - intervals: ts >= timestamp_text_ceil($1, TIMESTAMP)
                                      filter: v <= $2
                                """)
                        .assertsPlan(OUTER_COUNT_PLAN.formatted(
                                "(t0.ts>=$0::string and $1::int>=t0.v)",
                                "((ts>=$0::string and $1::int>=v) unless (null>=$0::string and $1::int>=null))"
                        ));
                assertQuery(residualSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("from first row", "count\n4\n", s -> {
                                    s.setStr(0, "2024-01-01T00:00");
                                    s.setInt(1, 30);
                                }),
                                BindVarTuple.ok("from second row", "count\n2\n", s -> {
                                    s.setStr(0, "2024-01-01T01:00");
                                    s.setInt(1, 30);
                                }),
                                BindVarTuple.ok("both NULL", "count\n2\n", s -> {
                                    s.setStr(0, null);
                                    s.setInt(1, Numbers.INT_NULL);
                                }),
                                BindVarTuple.fails("unparseable lo", INCONVERTIBLE_ABC, s -> {
                                    s.setStr(0, "abc");
                                    s.setInt(1, 30);
                                })
                        ));
                assertMatchesOrdinaryPlan(residualSql, context,
                        s -> {
                            s.setStr(0, "2024-01-01T00:00");
                            s.setInt(1, 30);
                        },
                        s -> {
                            s.setStr(0, null);
                            s.setInt(1, Numbers.INT_NULL);
                        },
                        s -> {
                            s.setStr(0, "2024-01-01T01:00");
                            s.setInt(1, Numbers.INT_NULL);
                        },
                        s -> {
                            s.setStr(0, "abc");
                            s.setInt(1, 30);
                        },
                        s -> {
                            s.setStr(0, "2024-01-01T00:00");
                            s.setInt(1, 30);
                        }
                );

                // The filter of the sub-query over t0 would stay over the rows of the whole scan.
                final String subquerySql = "SELECT count(*) FROM (SELECT * FROM t0 WHERE v > 15) t0 RIGHT JOIN t2 ON t2.k = t0.k"
                        + " WHERE t0.ts >= $1 AND t0.ts <= $2";
                bindVariableService.clear();
                setRange(bindVariableService, "2024-01-01T00:00", "2024-01-02T00:00");
                assertQuery(subquerySql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlanContaining("Group By", "Hash Right Join", "Conditional Filter", "Interval Scan", "filter: v > 15")
                        .assertsPlanContaining("Async Hash Join Group By", " unless ", "Frame forward scan on: t0");
                assertQuery(subquerySql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlanContaining("Conditional Filter", "Interval Scan")
                        .assertsPlanNotContaining("Conditional Filter", "Interval forward scan");
                assertQuery(subquerySql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("interval", "count\n2\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")),
                                BindVarTuple.ok("both NULL", "count\n4\n", s -> setRange(s, null, null)),
                                BindVarTuple.ok("later interval", "count\n3\n", s -> setRange(s, "2024-01-01T01:00", "2024-01-02T01:00")),
                                BindVarTuple.ok("lo NULL", "count\n0\n", s -> setRange(s, null, "2024-01-02T00:00"))
                        ));
                assertRangeMatchesOrdinaryPlan(subquerySql, context);

                execute("CREATE TABLE t3 (k INT, v INT, ts TIMESTAMP)");
                execute("INSERT INTO t3 SELECT k, v, ts FROM t0");
                final String plainSql = "SELECT count(*) FROM t3 RIGHT JOIN t2 ON t2.k = t3.k WHERE t3.ts >= $1 AND t3.ts <= $2";
                bindVariableService.clear();
                setRange(bindVariableService, "2024-01-01T00:00", "2024-01-02T00:00");
                assertQuery(plainSql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------------------
                                | Id | Operation                | Table | Workers |
                                ---------------------------------------------------
                                |  0 | Group By                 |       |       1 |
                                |* 1 | └─Filter                 |       |       1 |
                                |* 2 |   └─Hash Right Join      |       |       1 |
                                |* 3 |     ├─Conditional Filter |       |       1 |
                                |* 4 |     │ ├─Table Scan       | t3    |       1 |
                                |  5 |     │ └─Table Scan       | t3    |       1 |
                                |  6 |     └─Hash Build         |       |       1 |
                                |  7 |       └─Table Scan       | t2    |       1 |
                                ---------------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - filter: t3.ts >= timestamp_text_ceil($1, TIMESTAMP) AND t3.ts <= timestamp_text_floor($2, TIMESTAMP)
                                  2 - condition: t3.k = t2.k
                                  3 - guard: null::TIMESTAMP >= timestamp_text_ceil($1, TIMESTAMP) AND null::TIMESTAMP <= timestamp_text_floor($2, TIMESTAMP)
                                  4 - filter: ts >= timestamp_text_ceil($1, TIMESTAMP) AND ts <= timestamp_text_floor($2, TIMESTAMP)
                                """)
                        .assertsPlan(OUTER_COUNT_PLAN.replace("t0", "t3").formatted(
                                "(t3.ts>=$0::string and $1::string>=t3.ts)",
                                "((ts>=$0::string and $1::string>=ts) unless (null>=$0::string and $1::string>=null))"
                        ));
                assertQuery(plainSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("interval", "count\n4\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")),
                                BindVarTuple.ok("both NULL", "count\n2\n", s -> setRange(s, null, null)),
                                BindVarTuple.ok("later interval", "count\n3\n", s -> setRange(s, "2024-01-01T01:00", "2024-01-02T01:00"))
                        ));
                assertRangeMatchesOrdinaryPlan(plainSql, context);
            }
        });
    }

    // t0 holds more rows than t4, so the RIGHT JOIN cannot build it, and its reads split as for any join the GROUP BY
    // does not fuse into: by intervals, under a residual and under the filter of a sub-query.
    @Test
    public void testUnfusedRightJoinSplitsGuardedReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL");
            execute("CREATE TABLE t4 (k INT, w INT)");
            execute("INSERT INTO t4 VALUES (1, 100), (3, 300)");
            try (SqlExecutionContextImpl context = fusedContext()) {
                final String rangeSql = "SELECT count(*) FROM t0 RIGHT JOIN t4 ON t4.k = t0.k WHERE t0.ts >= $1 AND t0.ts <= $2";
                bindVariableService.clear();
                setRange(bindVariableService, "2024-01-01T00:00", "2024-01-02T00:00");
                assertUnfusedConditionalRead(context, rangeSql, "Interval forward scan on: t0");
                assertQuery(rangeSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("interval", "count\n2\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")),
                                BindVarTuple.ok("both NULL", "count\n0\n", s -> setRange(s, null, null)),
                                BindVarTuple.ok("later interval", "count\n1\n", s -> setRange(s, "2024-01-01T01:00", "2024-01-02T01:00"))
                        ));

                final String residualSql = "SELECT count(*) FROM t0 RIGHT JOIN t4 ON t4.k = t0.k WHERE t0.v = $1";
                bindVariableService.clear();
                bindVariableService.setInt(0, 10);
                assertUnfusedConditionalRead(context, residualSql, "filter: v=$0::int");
                assertQuery(residualSql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("10", "count\n1\n", s -> s.setInt(0, 10)),
                                BindVarTuple.ok("NULL", "count\n0\n", s -> s.setInt(0, Numbers.INT_NULL)),
                                BindVarTuple.ok("30", "count\n1\n", s -> s.setInt(0, 30)),
                                BindVarTuple.ok("20", "count\n0\n", s -> s.setInt(0, 20))
                        ));

                final String subquerySql = "SELECT count(*) FROM (SELECT * FROM t0 WHERE v > 15) t0 RIGHT JOIN t4 ON t4.k = t0.k"
                        + " WHERE t0.ts >= $1 AND t0.ts <= $2";
                bindVariableService.clear();
                setRange(bindVariableService, "2024-01-01T00:00", "2024-01-02T00:00");
                assertUnfusedConditionalRead(context, subquerySql, "Interval forward scan on: t0");
                assertQuery(subquerySql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("interval", "count\n1\n", s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")),
                                BindVarTuple.ok("both NULL", "count\n1\n", s -> setRange(s, null, null)),
                                BindVarTuple.ok("lo NULL", "count\n0\n", s -> setRange(s, null, "2024-01-02T00:00"))
                        ));
            }
        });
    }

    // string_agg() runs on one thread, so the GROUP BY cannot fuse into the join, and t0 reads either the rows the
    // index selects or the whole table, as the bind value decides.
    @Test
    public void testAggregateWithoutParallelismReadsTheIndex() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                final String sql = "SELECT count(*), sum(t2.w), string_agg(t0.sym::VARCHAR, ',')" + RIGHT_JOIN + " WHERE t0.sym = $1";
                bindVariableService.clear();
                bindVariableService.setStr(0, "a");
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlanContaining("Group By", "Hash Right Join", "Conditional Filter", "Frame Scan")
                        .assertsPlanContaining("Conditional Filter", "Index forward scan on: sym");
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .withBatchPlanContaining("Conditional Filter", "Frame Scan")
                        .assertsPlanNotContaining("unless", "Hash Join Group By");
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(
                                BindVarTuple.ok("a", "count\tsum\tstring_agg\n3\t501\ta,a,a\n", s -> s.setStr(0, "a")),
                                BindVarTuple.ok("b", "count\tsum\tstring_agg\n1\t200\tb\n", s -> s.setStr(0, "b")),
                                BindVarTuple.ok("NULL", "count\tsum\tstring_agg\n3\t1700\t\n", s -> s.setStr(0, null)),
                                BindVarTuple.ok("absent", "count\tsum\tstring_agg\n0\tnull\t\n", s -> s.setStr(0, "z"))
                        ));
            }
        });
    }

    // t0 reads the interval of the WHERE clause, whose rows each execution counts to choose the build, or
    // runs its filter on the workers, compiled or not.
    @Test
    public void testBuildKeepsCopiesThatLeaveItOnPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            execute("CREATE TABLE t1 (k INT, sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t1 SELECT * FROM t0");
            try (SqlExecutionContextImpl context = fusedContext()) {
                assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE t0.ts >= '2024-01-02'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan("""
                                ----------------------------------------------
                                | Id | Operation           | Table | Workers |
                                ----------------------------------------------
                                |  0 | Group By            |       |       1 |
                                |* 1 | └─Hash Join         |       |       1 |
                                |  2 |   ├─Table Scan      | t2    |       1 |
                                |  3 |   └─Hash Build      |       |       1 |
                                |* 4 |     └─Interval Scan | t0    |       1 |
                                ----------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - condition: t0.k = t2.k
                                  4 - intervals: ts in [2024-01-02, +inf)
                                
                                Note
                                  - operation 3 counts matches per key
                                """)
                        .withPlan("""
                                Hash Join Group By Build Choice
                                  builds: input with fewer rows in its intervals
                                    Primary
                                        Async Hash Join Group By workers: 4
                                          logicalJoinType: inner
                                          physicalJoinType: inner
                                          inputSwapped: true
                                          condition: t2.k=t0.k
                                          buildStrategy: shared
                                          aggregation: scalar
                                          countStrategy: per key
                                          values: [count(*)]
                                            Probe
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t2
                                            Build
                                                PageFrame
                                                    Row forward scan
                                                    Interval forward scan on: t0
                                                      intervals: [("2024-01-02T00:00:00.000000Z","MAX")]
                                    Alternate
                                        Async Hash Join Group By workers: 4
                                          logicalJoinType: inner
                                          physicalJoinType: inner
                                          inputSwapped: false
                                          condition: t0.k=t2.k
                                          buildStrategy: shared
                                          aggregation: scalar
                                          countStrategy: per key
                                          values: [count(*)]
                                            Probe
                                                PageFrame
                                                    Row forward scan
                                                    Interval forward scan on: t0
                                                      intervals: [("2024-01-02T00:00:00.000000Z","MAX")]
                                            Build
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t2
                                """)
                        .returns("count\n2\n");
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    context.setJitMode(jitMode);
                    assertQuery("SELECT count(*) FROM t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t1.sym = 'a'")
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlan("""
                                    -------------------------------------------
                                    | Id | Operation        | Table | Workers |
                                    -------------------------------------------
                                    |  0 | Group By         |       |       1 |
                                    |* 1 | └─Hash Join      |       |       1 |
                                    |  2 |   ├─Table Scan   | t2    |       1 |
                                    |  3 |   └─Hash Build   |       |       1 |
                                    |* 4 |     └─Table Scan | t1    |       1 |
                                    -------------------------------------------
                                    
                                      0 - values: [count()]
                                      1 - condition: t1.k = t2.k
                                      4 - filter: t1.sym = 'a'
                                    
                                    Note
                                      - operation 3 counts matches per key
                                    """)
                            .withPlan("""
                                    Async Hash Join Group By workers: 4
                                      logicalJoinType: inner
                                      physicalJoinType: inner
                                      inputSwapped: true
                                      condition: t2.k=t1.k
                                      buildStrategy: shared
                                      aggregation: scalar
                                      countStrategy: per key
                                      values: [count(*)]
                                      %s: sym='a'
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                        Build
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t1
                                    """.formatted(jitMode == SqlJitMode.JIT_MODE_ENABLED ? "buildJitFilter" : "buildFilter"))
                            .returns("count\n3\n");
                }
            }
        });
    }

    // A cheap and an expensive conjunct both reject NULL, so each runs once, over the rows of t1. A conjunct that may
    // fail, as geo_distance_meters() does on coordinates out of range, stays after the join, which drops the rows of
    // t1 that match no row of t2.
    @Test
    public void testBuildMixedCheapAndExpensivePostJoinFilter() throws Exception {
        assertMemoryLeak(() -> {
            createT2();
            execute("CREATE TABLE t1 (k INT, sym SYMBOL, v INT, lat DOUBLE, lon DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 'a', 10, 0.1, 0.1, '2024-01-01T00:00'),
                    (2, 'b', 20, 0.2, 0.2, '2024-01-01T01:00'),
                    (3, 'a', 30, 50.0, 50.0, '2024-01-02T00:00'),
                    (4, null, 40, null, null, '2024-01-02T01:00'),
                    (5, 'c', 50, 0.3, 0.3, '2024-01-03T00:00')
                    """);
            try (SqlExecutionContextImpl context = fusedContext()) {
                assertQuery("SELECT count(*) FROM t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t1.v > 15 AND t1.lat * t1.lon < 1.0")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Group By         |       |       1 |
                                |* 1 | └─Hash Join      |       |       1 |
                                |  2 |   ├─Table Scan   | t2    |       1 |
                                |  3 |   └─Hash Build   |       |       1 |
                                |* 4 |     └─Table Scan | t1    |       1 |
                                -------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - condition: t1.k = t2.k
                                  4 - filter: t1.v > 15 AND t1.lat * t1.lon < 1.0
                                
                                Note
                                  - operation 3 counts matches per key
                                """)
                        .withPlan("""
                                Async Hash Join Group By workers: 4
                                  logicalJoinType: inner
                                  physicalJoinType: inner
                                  inputSwapped: true
                                  condition: t2.k=t1.k
                                  buildStrategy: shared
                                  aggregation: scalar
                                  countStrategy: per key
                                  values: [count(*)]
                                  buildJitFilter: (15<v and lat*lon<1.0)
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                                    Build
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t1
                                """)
                        .returns("count\n1\n");
                assertQuery("SELECT count(*) FROM t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t1.v > 15 AND geo_distance_meters(t1.lat, t1.lon, 0.0, 0.0) < 500000")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan("""
                                ---------------------------------------------
                                | Id | Operation          | Table | Workers |
                                ---------------------------------------------
                                |  0 | Group By           |       |       1 |
                                |* 1 | └─Filter           |       |       1 |
                                |* 2 |   └─Hash Join      |       |       1 |
                                |  3 |     ├─Table Scan   | t2    |       1 |
                                |  4 |     └─Hash Build   |       |       1 |
                                |* 5 |       └─Table Scan | t1    |       1 |
                                ---------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - filter: geo_distance_meters(t1.lat, t1.lon, 0.0, 0.0) < 500000
                                  2 - condition: t1.k = t2.k
                                  5 - filter: t1.v > 15
                                """)
                        .withPlan("""
                                Async Hash Join Group By workers: 4
                                  logicalJoinType: inner
                                  physicalJoinType: inner
                                  inputSwapped: true
                                  condition: t2.k=t1.k
                                  buildStrategy: shared
                                  buildPayload: copied when the probe is large enough
                                  aggregation: scalar
                                  values: [count(*)]
                                  postJoinFilter: geo_distance_meters(t1.lat,t1.lon,0.0,0.0)<500000
                                  buildJitFilter: 15<v
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                                    Build
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t1
                                """)
                        .returns("count\n1\n");
            }
        });
    }

    // The build reads page frames for t0.sym = 'a' and t0.sym IN ('a', 'b') with each kind of SYMBOL
    // index, the covering one included.
    @Test
    public void testIndexKinds() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl context = fusedContext()) {
                for (String indexKind : INDEX_KINDS) {
                    createTables("SYMBOL " + indexKind);
                    assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 3);
                    assertFusedCount(context, "t0.sym IN ('a', 'b')", "sym in [a,b]", 4);
                    execute("DROP TABLE t0");
                    execute("DROP TABLE t2");
                }
            }
        });
    }

    @Test
    public void testIndexedSymbolEquality() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 3);
                // no row of t2 matches the one row of t0 with c
                assertFusedCount(context, "t0.sym = 'c'", "sym='c'", 0);
                assertFusedCount(context, "t0.sym = 'a' AND t0.v > 15", "(sym='a' and 15<v)", 1);
                assertQuery("SELECT t0.k, count(*) c, sum(t2.w) w" + RIGHT_JOIN + " WHERE t0.sym = 'a' ORDER BY t0.k")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlan("""
                                ---------------------------------------------
                                | Id | Operation          | Table | Workers |
                                ---------------------------------------------
                                |  0 | Sort               |       |       1 |
                                |  1 | └─Group By         |       |       1 |
                                |* 2 |   └─Hash Join      |       |       1 |
                                |  3 |     ├─Table Scan   | t2    |       1 |
                                |  4 |     └─Hash Build   |       |       1 |
                                |* 5 |       └─Frame Scan | t0    |       1 |
                                ---------------------------------------------
                                
                                  0 - keys: [k]
                                  1 - keys: [t0.k]
                                      values: [count() AS c, sum(t2.w) AS w]
                                      groups: by build row where join keys are unique and far apart
                                  2 - condition: t0.k = t2.k
                                  5 - filter: sym = 'a'
                                      selectivity: at least 1 of 2 sampled rows, threshold 1/4
                                """)
                        .withPlan("""
                                Encode sort light
                                  keys: [k]
                                    Async Hash Join Group By workers: 4
                                      logicalJoinType: inner
                                      physicalJoinType: inner
                                      inputSwapped: true
                                      condition: t2.k=t0.k
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [k]
                                      values: [count(*),sum(t2.w)]
                                      buildJitFilter: sym='a'
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                        Build
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                """)
                        .returns("""
                                k\tc\tw
                                1\t2\t201
                                3\t1\t300
                                """);
            }
        });
    }

    @Test
    public void testIndexedSymbolInList() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                assertQuery("SELECT t0.sym, count(*) c, sum(t2.w) w" + RIGHT_JOIN + " WHERE t0.sym IN ('a', 'b') ORDER BY t0.sym")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlan("""
                                ---------------------------------------------
                                | Id | Operation          | Table | Workers |
                                ---------------------------------------------
                                |  0 | Sort               |       |       1 |
                                |  1 | └─Group By         |       |       1 |
                                |* 2 |   └─Hash Join      |       |       1 |
                                |  3 |     ├─Table Scan   | t2    |       1 |
                                |  4 |     └─Hash Build   |       |       1 |
                                |* 5 |       └─Frame Scan | t0    |       1 |
                                ---------------------------------------------
                                
                                  0 - keys: [sym]
                                  1 - keys: [t0.sym]
                                      values: [count() AS c, sum(t2.w) AS w]
                                  2 - condition: t0.k = t2.k
                                  5 - filter: sym IN ('a', 'b')
                                      selectivity: at least 1 of 2 sampled rows, threshold 1/20
                                """)
                        .withPlan("""
                                Encode sort light
                                  keys: [sym]
                                    Async Hash Join Group By workers: 4
                                      logicalJoinType: inner
                                      physicalJoinType: inner
                                      inputSwapped: true
                                      condition: t2.k=t0.k
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [sym]
                                      values: [count(*),sum(t2.w)]
                                      buildJitFilter: sym in [a,b]
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                        Build
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                """)
                        .returns("""
                                sym\tc\tw
                                a\t3\t501
                                b\t1\t200
                                """);
            }
        });
    }

    // t0 spans many page frames and partitions, and t2 repeats some keys of t0 and holds keys that
    // t0 lacks. The counts come from the rows' formulas, and each query also matches the ordinary
    // plan. With the parallel filter off, no worker can filter the page frames, so t0 keeps its index.
    @Test
    public void testManyFramesMatchOrdinaryPlan() throws Exception {
        assertMemoryLeak(() -> {
            // t0: k = x, sym = 's' || (x % 5), v = x % 100, for x in 1..2_000
            execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t0 SELECT x::INT, ('s' || (x % 5))::SYMBOL, (x % 100)::INT,
                    timestamp_sequence('2024-01-01', 300_000_000L) FROM long_sequence(2_000)""");
            // t2: k = x % 2_100, for x in 1..2_400
            execute("CREATE TABLE t2 (k INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t2 SELECT (x % 2_100)::INT, x::INT,
                    timestamp_sequence('2024-01-01', 250_000_000L) FROM long_sequence(2_400)""");
            try (SqlExecutionContextImpl context = fusedContext()) {
                context.changePageFrameSizes(64, 64);
                for (boolean isParallelFilter : new boolean[]{true, false}) {
                    context.setParallelFilterEnabled(isParallelFilter);
                    assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = 's1'")
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("Group By", "Hash Join", isParallelFilter ? "Table Scan" : "Index Scan", "counts matches per key")
                            .withPlanContaining(isParallelFilter ? "buildJitFilter: sym='s1'" : "Index forward scan")
                            .withPlanNotContaining(isParallelFilter ? "Index forward scan" : "Hash Join Group By")
                            .returns("count\n" + countMatches(1) + "\n");
                    assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym IN ('s1', 's3')")
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withBatchPlanContaining("Group By", "Hash Join", isParallelFilter ? "Table Scan" : "Frame Scan", "counts matches per key")
                            .withPlanContaining(isParallelFilter ? "buildJitFilter: sym in [s1,s3]" : "Index forward scan")
                            .withPlanNotContaining(isParallelFilter ? "Index forward scan" : "Hash Join Group By")
                            .returns("count\n" + (countMatches(1) + countMatches(3)) + "\n");
                    assertDifferential("SELECT t0.v, count(*) c, sum(t2.w) w" + RIGHT_JOIN + " WHERE t0.sym = 's2' ORDER BY t0.v", context, isParallelFilter);
                    assertDifferential("SELECT t0.sym, count(*) c, sum(t0.v) v" + RIGHT_JOIN + " WHERE t0.sym IN ('s0', 's4') AND t0.v < 50 ORDER BY t0.sym", context, isParallelFilter);
                }
            }
        });
    }

    // With the fused plan off, the ordinary plan reads t0 through the index, whichever input it hashes.
    @Test
    public void testOrdinaryPlanKeepsCopies() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            execute("CREATE TABLE t3 (k INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t3 VALUES (1, 100, '2024-01-01T00:00'), (3, 300, '2024-01-02T00:00'), (9, 900, '2024-01-03T00:00')");
            try (SqlExecutionContextImpl context = fusedContext()) {
                context.setParallelHashJoinGroupByEnabled(false);
                assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t3 ON t3.k = t0.k WHERE t0.sym = 'a'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Group By         |       |       1 |
                                |* 1 | └─Hash Join      |       |       1 |
                                |* 2 |   ├─Frame Scan   | t0    |       1 |
                                |  3 |   └─Hash Build   |       |       1 |
                                |  4 |     └─Table Scan | t3    |       1 |
                                -------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - condition: t0.k = t3.k
                                  2 - filter: sym = 'a'
                                      selectivity: at least 1 of 2 sampled rows, threshold 1/4
                                
                                Note
                                  - operation 3 counts matches per key
                                """)
                        .withPlan("""
                                Count
                                    Hash Join Light
                                      condition: t3.k=t0.k
                                        DeferredSingleSymbolFilterPageFrame
                                            Index forward scan on: sym deferred: true
                                              filter: sym='a'
                                            Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t3
                                """)
                        .returns("count\n2\n");
                assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = 'a'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlan("""
                                -------------------------------------------
                                | Id | Operation        | Table | Workers |
                                -------------------------------------------
                                |  0 | Group By         |       |       1 |
                                |* 1 | └─Hash Join      |       |       1 |
                                |  2 |   ├─Table Scan   | t2    |       1 |
                                |  3 |   └─Hash Build   |       |       1 |
                                |* 4 |     └─Frame Scan | t0    |       1 |
                                -------------------------------------------
                                
                                  0 - values: [count()]
                                  1 - condition: t0.k = t2.k
                                  4 - filter: sym = 'a'
                                      selectivity: at least 1 of 2 sampled rows, threshold 1/4
                                
                                Note
                                  - operation 3 counts matches per key
                                """)
                        .withPlan("""
                                Count
                                    Hash Join Light
                                      condition: t2.k=t0.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                                        Hash
                                            DeferredSingleSymbolFilterPageFrame
                                                Index forward scan on: sym deferred: true
                                                  filter: sym='a'
                                                Frame forward scan on: t0
                                """)
                        .returns("count\n3\n");
            }
        });
    }

    // With the parallel filter off, no worker can filter the page frames of t0, so the ordinary plan
    // filters its rows, from the index where there is one.
    @Test
    public void testParallelFilterOff() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                context.setParallelFilterEnabled(false);
                assertOrdinaryPlanCount(context, "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.v > 15", "filter: 15<v", 3);
                assertOrdinaryPlanCount(context, "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = 'a'", "Index forward scan on: sym", 3);
                assertOrdinaryPlanCount(context, "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = 'a' AND t0.v > 15", "Index forward scan on: sym", 1);
            }
        });
    }

    // The aggregate under ORDER BY and LIMIT, a window function and UNION ALL keeps the fused plan.
    @Test
    public void testQueryContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                final String keyed = "SELECT t0.k, count(*) c" + RIGHT_JOIN + " WHERE t0.sym IN ('a', 'b')";
                assertQuery(keyed + " ORDER BY t0.k LIMIT 2")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Top K", "Group By", "Hash Join", "sym IN ('a', 'b')")
                        .withPlanContaining("Async Hash Join Group By", "buildJitFilter: sym in [a,b]")
                        .withPlanNotContaining("Index forward scan")
                        .returns("""
                                k\tc
                                1\t2
                                2\t1
                                """);
                assertQuery(keyed + " ORDER BY t0.k LIMIT -1")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Top K", "limit: -1", "Group By", "Hash Join", "sym IN ('a', 'b')")
                        .withPlanContaining("Async Hash Join Group By", "buildJitFilter: sym in [a,b]")
                        .withPlanNotContaining("Index forward scan")
                        .returns("""
                                k\tc
                                3\t1
                                """);
                assertQuery("SELECT k, c, row_number() OVER (ORDER BY k) n FROM (SELECT t0.k, count(*) c" + RIGHT_JOIN + " WHERE t0.sym = 'a') ORDER BY k")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlanContaining("Cached Window", "Group By", "Hash Join", "sym = 'a'")
                        .withPlanContaining("Async Hash Join Group By", "buildJitFilter: sym='a'")
                        .withPlanNotContaining("Index forward scan")
                        .returns("""
                                k\tc\tn
                                1\t2\t1
                                3\t1\t2
                                """);
                assertQuery("SELECT count(*) c" + RIGHT_JOIN + " WHERE t0.sym = 'a' UNION ALL SELECT count(*) c" + RIGHT_JOIN + " WHERE t0.sym = 'b'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Union All", "Group By", "Hash Join", "sym = 'a'", "sym = 'b'")
                        .withPlanContaining("buildJitFilter: sym='a'", "buildJitFilter: sym='b'")
                        .withPlanNotContaining("Index forward scan")
                        .returns("""
                                c
                                3
                                1
                                """);
            }
        });
    }

    // A compiled query reads new rows, and a query compiled after DROP INDEX keeps the copy as the
    // filter of its build. The factory compiled before DROP INDEX asks for a recompile.
    @Test
    public void testReuseAfterDataAndIndexChange() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                final String sql = "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = 'a'";
                try (RecordCursorFactory factory = engine.select(sql, context)) {
                    final String planText = plan(factory, context);
                    if (!isBatchEngine()) {
                        Assert.assertTrue(planText.contains("Async Hash Join Group By"));
                    } else {
                        Assert.assertTrue(planText, planText.contains("Group By") && planText.contains("Hash Join"));
                    }
                    Assert.assertEquals(3, count(factory, context));
                    // the new row of t0 matches the row of t2 with k 6, and t0 still holds fewer rows
                    execute("INSERT INTO t0 VALUES (6, 'a', 60, '2024-01-03T01:00')");
                    Assert.assertEquals(4, count(factory, context));
                    execute("ALTER TABLE t0 ALTER COLUMN sym DROP INDEX");
                    try {
                        count(factory, context);
                        Assert.fail("expected the factory to report its table reference out of date");
                    } catch (TableReferenceOutOfDateException ignore) {
                    }
                }
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Group By", "Hash Join", "t0.sym = 'a'", "counts matches per key")
                        .withPlanContaining("Async Hash Join Group By", "physicalJoinType: inner", "countStrategy: per key", "buildJitFilter: sym='a'")
                        .withPlanNotContaining("postJoinFilter:")
                        .returns("count\n4\n");
                execute("TRUNCATE TABLE t0");
                assertFusedPlanCount(context, sql, "Async Hash Join Group By", 0);
            }
        });
    }

    // The fused plan reads every row of both tables, and the ordinary plan those the index selects of
    // t0, so the index wins while it selects few of them. t0 holds 4_000 rows over 1_000 symbols, four
    // each, and t2 ten rows.
    @Test
    public void testSelectiveIndexKeepsOrdinaryPlan() throws Exception {
        assertMemoryLeak(() -> {
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING INCLUDE (k, v)"}) {
                execute("CREATE TABLE t0 (k INT, sym SYMBOL " + index + ", plain SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t0 SELECT (x % 1_000)::INT, ('s' || (x % 1_000))::SYMBOL, ('s' || (x % 1_000))::SYMBOL, x::INT,
                        timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(4_000)""");
                execute("CREATE TABLE t2 (k INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t2 SELECT x::INT, x::INT, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(10)");
                final StringBuilder keys = new StringBuilder("'s1'");
                for (int i = 2; i <= 200; i++) {
                    keys.append(", 's").append(i).append('\'');
                }
                final String indexRead = index.equals("INDEX") ? "Index forward scan on: sym" : "CoveringIndex";
                try (SqlExecutionContextImpl context = fusedContext()) {
                    for (String join : new String[]{" FROM t0 JOIN t2 ON t2.k = t0.k", " FROM t2 JOIN t0 ON t2.k = t0.k", RIGHT_JOIN}) {
                        final String count = "SELECT count(*)" + join;
                        assertOrdinaryPlanCount(context, count + " WHERE t0.sym = 's1'", indexRead, 4);
                        assertOrdinaryPlanCount(context, count + " WHERE t0.sym IN ('s1', 's2', 's11')", indexRead, 8);
                        assertOrdinaryPlanCount(context, count + " WHERE t0.sym = 's1' AND t0.v > 1_000", indexRead, 3);
                        assertFusedPlanCount(context, count + " WHERE t0.sym IN (" + keys + ")", "Frame forward scan on: t0", 40);
                        // without an index to read, the fused plan filters the same rows
                        assertFusedPlanCount(context, count + " WHERE t0.plain = 's1'", "plain='s1'", 4);
                    }
                    // the other symbols are nearly every row
                    assertFusedPlanCount(context, "SELECT count(*) FROM t0 JOIN t2 ON t2.k = t0.k WHERE t0.sym != 's1'", "sym!='s1'", 36);
                    // a bind variable names one symbol
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "s1");
                    assertOrdinaryPlanCount(context, "SELECT count(*) FROM t0 JOIN t2 ON t2.k = t0.k WHERE t0.sym = $1", indexRead, 4);
                    // 4_000 more rows of t2, which the ordinary plan would hash or probe one by one
                    execute("INSERT INTO t2 SELECT x::INT, x::INT, timestamp_sequence('2024-01-02', 60_000_000L) FROM long_sequence(4_000)");
                    for (String join : new String[]{" FROM t0 JOIN t2 ON t2.k = t0.k", " FROM t2 JOIN t0 ON t2.k = t0.k", RIGHT_JOIN}) {
                        assertFusedPlanCount(context, "SELECT count(*)" + join + " WHERE t0.sym = 's1'", "sym='s1'", 8);
                        // no bound holds for the rows the filter of t2 leaves, so the index stays
                        assertOrdinaryPlanCount(context, "SELECT count(*)" + join + " WHERE t0.sym = 's1' AND t2.w > 10", indexRead, 0);
                    }
                    assertFusedPlanCount(context, "SELECT count(*) FROM t0 JOIN t2 ON t2.k = t0.k WHERE t0.sym = $1", "sym=$0::string", 8);
                    assertDifferential("SELECT t0.v, count(*) c, sum(t2.w) w FROM t0 JOIN t2 ON t2.k = t0.k WHERE t0.sym = 's1' ORDER BY t0.v", context, true);
                    // an aggregate the fused plan does not support keeps the index
                    assertDifferential("SELECT mode(t0.v) FROM t0 JOIN t2 ON t2.k = t0.k WHERE t0.sym = 's1'", context, false);
                }
                execute("DROP TABLE t0");
                execute("DROP TABLE t2");
            }
        });
    }

    // The filter of the query joins the one of the sub-query of t0 in the build, whichever of them the
    // index could serve, and an INNER join takes the same plan.
    @Test
    public void testSubQueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'", "buildJitFilter: sym='a'", 3);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT k, sym FROM t0) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'", "buildJitFilter: sym='a'", 3);
                assertFusedPlanCount(context, "WITH c AS (SELECT * FROM t0) SELECT count(*) FROM c RIGHT JOIN t2 ON t2.k = c.k WHERE c.sym = 'a'", "buildJitFilter: sym='a'", 3);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0 WHERE v > 15) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'",
                        "buildJitFilter: (15<v and sym='a')", 1);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0 WHERE v > 15 AND k > 0) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'",
                        "buildJitFilter: (15<v and 0<k and sym='a')", 1);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0 WHERE starts_with(sym, 'a')) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'",
                        "buildJitFilter: (starts_with(sym,'a') and sym='a')", 3);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0 WHERE sym = 'a') t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'", "buildJitFilter: (sym='a' and sym='a')", 3);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0 WHERE sym = 'a') t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.v > 15",
                        "buildJitFilter: (sym='a' and 15<v)", 1);
                assertFusedPlanCount(context, "SELECT count(*) FROM t0 JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a' AND starts_with(t0.sym, 'a')",
                        "buildJitFilter: (sym='a' and starts_with(sym,'a'))", 3);
            }
        });
    }

    // The build filters the page frames of t0 on every table layout.
    @Test
    public void testTableLayouts() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl context = fusedContext()) {
                // WAL
                createT2();
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t0 VALUES " + T0_ROWS);
                drainWalQueue();
                assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 3);
                execute("DROP TABLE t0");

                // Parquet partitions, the last one native
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t0 VALUES " + T0_ROWS);
                execute("ALTER TABLE t0 CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
                assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 3);
                execute("DROP TABLE t0");

                // not partitioned
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP)");
                execute("INSERT INTO t0 VALUES " + T0_ROWS);
                assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 3);
                execute("DROP TABLE t0");

                // sym added after the first three rows, which read NULL from its column top; of the
                // two rows with 'a', only k 4 finds a row of t2
                execute("CREATE TABLE t0 (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t0 VALUES (1, 10, '2024-01-01T00:00'), (2, 20, '2024-01-01T01:00'), (3, 30, '2024-01-02T00:00')");
                execute("ALTER TABLE t0 ADD COLUMN sym SYMBOL INDEX");
                execute("INSERT INTO t0 (k, v, ts, sym) VALUES (4, 40, '2024-01-02T01:00', 'a'), (5, 50, '2024-01-03T00:00', 'a')");
                assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 1);
                execute("DROP TABLE t0");

                // empty, and every sym NULL
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 0);
                execute("INSERT INTO t0 VALUES (1, null, 10, '2024-01-01T00:00'), (3, null, 30, '2024-01-02T00:00')");
                assertFusedCount(context, "t0.sym = 'a'", "sym='a'", 0);
                assertFusedCount(context, "t0.sym IN ('a', 'b')", "sym in [a,b]", 0);
            }
        });
    }

    private static long count(RecordCursorFactory factory, SqlExecutionContextImpl context) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(cursor.hasNext());
            final long count = cursor.getRecord().getLong(0);
            Assert.assertFalse(cursor.hasNext());
            return count;
        }
    }

    // One compiled fused factory and one compiled ordinary factory return the same rows, or fail on the same value, for
    // each set of bind values in turn, which flips the guard between the executions.
    private static void assertMatchesOrdinaryPlan(String sql, SqlExecutionContextImpl context, BindVariableTestSetter... binds) throws Exception {
        bindVariableService.clear();
        binds[0].assignBindVariables(bindVariableService);
        try (RecordCursorFactory fused = select(sql, context)) {
            if (!isBatchEngine()) {
                // Batch uses separate vectorized Hash Join and Group By operators rather than legacy fused HJGB.
                Assert.assertTrue(plan(fused, context).contains("Hash Join Group By"));
            }
            final RecordCursorFactory ordinary;
            final QueryEngine prevEngine = context.getQueryEngine();
            context.setParallelHashJoinGroupByEnabled(false);
            // Compare batch against the LEGACY ordinary baseline.
            context.setQueryEngine(QueryEngine.LEGACY);
            try {
                ordinary = select(sql, context);
            } finally {
                context.setQueryEngine(prevEngine);
                context.setParallelHashJoinGroupByEnabled(true);
            }
            try (ordinary) {
                Assert.assertFalse(plan(ordinary, context).contains("Hash Join Group By"));
                for (BindVariableTestSetter bind : binds) {
                    bindVariableService.clear();
                    bind.assignBindVariables(bindVariableService);
                    final String expected;
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try {
                        expected = outcome(ordinary, context);
                    } finally {
                        context.setQueryEngine(prevEngine);
                    }
                    Assert.assertEquals(sql, expected, outcome(fused, context));
                }
            }
        }
    }

    private static void assertRangeMatchesOrdinaryPlan(String sql, SqlExecutionContextImpl context) throws Exception {
        assertMatchesOrdinaryPlan(sql, context,
                s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00"),
                s -> setRange(s, null, null),
                s -> setRange(s, "2024-01-01T01:00", "2024-01-03T00:00"),
                s -> setRange(s, null, "2024-01-02T00:00"),
                s -> setRange(s, "abc", "2024-01-02T00:00"),
                s -> setRange(s, "2024-01-01T00:00", "abc"),
                s -> setRange(s, "2024-01-01T00:00", "2024-01-02T00:00")
        );
    }

    private static ObjList<BindVarTuple> cases(BindVarTuple... cases) {
        final ObjList<BindVarTuple> list = new ObjList<>(cases.length);
        for (BindVarTuple c : cases) {
            list.add(c);
        }
        return list;
    }

    // The rows of t0 RIGHT JOIN t2 in testManyFramesMatchOrdinaryPlan() whose t0.sym is 's' || symbol:
    // the row of t2 with key x % 2_100 matches the row of t0 with k = x % 2_100 when that k is in t0.
    private static long countMatches(int symbol) {
        long count = 0;
        for (int x = 1; x <= 2_400; x++) {
            final int k = x % 2_100;
            if (k >= 1 && k <= 2_000 && k % 5 == symbol) {
                count++;
            }
        }
        return count;
    }

    // The plan of a query whose WHERE clause is a range on bind variables that the intervals of t0.ts implement: the
    // build reads the page frames of the interval scan or of the whole table, as the guard picks.
    private static String guardedIntervalPlan(String values, String buildOnFilter) {
        return """
                Async Hash Join Group By workers: 4
                  logicalJoinType: right outer
                  physicalJoinType: left outer
                  inputSwapped: true
                  condition: t2.k=t0.k
                  buildStrategy: shared
                  buildPayload: copied when the probe is large enough
                  aggregation: scalar
                  values: %s
                  postJoinFilter: (t0.ts>=$0::string and $1::string>=t0.ts)
                %s    Probe
                        PageFrame
                            Row forward scan
                            Frame forward scan on: t2
                    Build
                        Conditional Filter guard: (null>=$0::string and $1::string>=null)
                            PageFrame
                                Row forward scan
                                Interval forward scan on: t0
                                  intervals: [("2024-01-01T00:00:00.000000Z","2024-01-02T00:00:00.000000Z")]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: t0
                """.formatted(values, buildOnFilter == null ? "" : "  buildOnFilter: " + buildOnFilter + "\n");
    }

    private static String outcome(RecordCursorFactory factory, SqlExecutionContextImpl context) throws Exception {
        try {
            return HashJoinGroupByQualificationTest.result(factory, context);
        } catch (ImplicitCastException e) {
            return e.getFlyweightMessage().toString();
        }
    }

    private static void setRange(BindVariableService bindVariableService, String lo, String hi) throws SqlException {
        bindVariableService.setStr(0, lo);
        bindVariableService.setStr(1, hi);
    }

    private static void createT2() throws Exception {
        execute("CREATE TABLE t2 (k INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO t2 VALUES (1, 100, '2024-01-01T00:00'), (1, 101, '2024-01-01T01:00'), (2, 200, '2024-01-01T02:00'),
                (3, 300, '2024-01-02T00:00'), (4, 400, '2024-01-02T01:00'), (6, 600, '2024-01-03T00:00'),
                (null, 700, '2024-01-03T01:00')""");
    }

    private static void createTables(String symbolType) throws Exception {
        execute("CREATE TABLE t0 (k INT, sym " + symbolType + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO t0 VALUES " + T0_ROWS);
        createT2();
    }

    private static SqlExecutionContextImpl fusedContext() {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, WORKER_COUNT)
                .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null);
        context.setParallelGroupByEnabled(true);
        context.setParallelHashJoinGroupByEnabled(true);
        return context;
    }

    private void assertFusedCount(SqlExecutionContextImpl context, String where, String buildFilter, long count) throws Exception {
        assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE " + where)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withBatchPlanContaining("Group By", "Hash Join", "Table Scan", "counts matches per key")
                .withPlan(FUSED_COUNT_PLAN.formatted(buildFilter))
                .returns("count\n" + count + "\n");
    }

    private void assertFusedPlanCount(SqlExecutionContextImpl context, String sql, String planFragment, long count) throws Exception {
        assertQuery(sql)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withBatchPlanContaining("Group By", "Hash Join")
                .withPlanContaining("Hash Join Group By workers: 4", planFragment)
                .withPlanNotContaining("Index forward scan")
                .returns("count\n" + count + "\n");
    }

    private void assertOrdinaryPlanCount(SqlExecutionContextImpl context, String sql, String planFragment, long count) throws Exception {
        assertQuery(sql)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withBatchPlanContaining("Group By", "Hash Join")
                .withPlanContaining(planFragment)
                .withPlanNotContaining("Hash Join Group By")
                .returns("count\n" + count + "\n");
    }

    private void assertUnfusedConditionalRead(SqlExecutionContextImpl context, String sql, String filteredRead) throws Exception {
        assertQuery(sql)
                .withContext(context)
                .noLeakCheck()
                .withBatchPlanContaining("Group By", "Hash Right Join", "Conditional Filter")
                .assertsPlanContaining("Hash Right Outer Join", "Conditional Filter", filteredRead, "Frame forward scan on: t0");
        assertQuery(sql)
                .withContext(context)
                .noLeakCheck()
                .withBatchPlanContaining("Conditional Filter")
                .assertsPlanNotContaining("Hash Join Group By", " unless ");
    }
}
