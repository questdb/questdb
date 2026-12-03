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

import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.assertDifferential;
import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.plan;

/**
 * Covers RIGHT JOIN aggregates whose WHERE clause filters t0, the table before the join, which the
 * join NULL-extends. SqlOptimiser keeps such a conjunct after the join and copies it into the scan
 * of t0. The fused hash join GROUP BY builds t0 and walks the page frames of its scan. When a copy
 * turns that scan into an index scan, or, with the parallel filter off, puts a serial filter over
 * it, SqlCodeGenerator compiles the build again without the copies: the query takes the fused plan
 * that it takes without them, and the post-join filter applies each conjunct. The ordinary plan,
 * and a fused plan whose build the copies leave on page frames, keep the copies.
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
    // The plan that the query takes when the build of t0 scans every row of t0, as without the copy.
    private static final String FUSED_COUNT_PLAN = """
            Async Hash Join Group By workers: 4
              logicalJoinType: right outer
              physicalJoinType: inner
              inputSwapped: true
              condition: t2.k=t0.k
              buildStrategy: shared
              buildPayload: copied when the probe is large enough
              aggregation: scalar
              values: [count(*)]
              postJoinFilter: %s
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
    private static final String RIGHT_JOIN = " FROM t0 RIGHT JOIN t2 ON t2.k = t0.k";
    private static final String T0_ROWS = """
            (1, 'a', 10, '2024-01-01T00:00'), (2, 'b', 20, '2024-01-01T01:00'), (3, 'a', 30, '2024-01-02T00:00'),
            (4, null, 40, '2024-01-02T01:00'), (5, 'c', 50, '2024-01-03T00:00')""";
    private static final int WORKER_COUNT = 4;

    // A bind variable is not NULL-rejecting, so t0.sym = $1 takes a copy only because t0.v > 15 is,
    // and the copy of t0.sym = $1 makes the index scan. A NULL value matches the row of t0 whose sym
    // is NULL, as NULL = NULL holds, while t0.v > 15 drops the rows that the join NULL-extends.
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
                        .assertsPlan(FUSED_COUNT_PLAN.formatted("(t0.sym=$0::string and 15<t0.v)"));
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

                // Conditional scan filter on a bare bind equality (t0.v = $1 and indexed t0.sym = $1):
                // build strips the non-framed conditional copy on retry so the fused parallel plan stays active.
                // Null-rejection is only decided at runtime, so physicalJoinType remains left outer.
                final String eqIntSql = "SELECT count(*)" + RIGHT_JOIN + " WHERE t0.v = $1";
                bindVariableService.clear();
                bindVariableService.setInt(0, 10);
                assertQuery(eqIntSql)
                        .withContext(context)
                        .noLeakCheck()
                        .assertsPlan(FUSED_COUNT_PLAN.replace("physicalJoinType: inner", "physicalJoinType: left outer").formatted("t0.v=$0::int"));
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
                        .assertsPlan(FUSED_COUNT_PLAN.replace("physicalJoinType: inner", "physicalJoinType: left outer").formatted("t0.sym=$0::string"));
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

    // A copy that leaves the build on page frames stays on it: an interval scan, and a filter that the
    // build steals and runs on the workers, compiled or not.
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
                        .withPlan("""
                                Async Hash Join Group By workers: 4
                                  logicalJoinType: right outer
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
                                """)
                        .returns("count\n2\n");
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    context.setJitMode(jitMode);
                    assertQuery("SELECT count(*) FROM t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t1.sym = 'a'")
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlan("""
                                    Async Hash Join Group By workers: 4
                                      logicalJoinType: right outer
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

    // With a cheap conjunct and an expensive conjunct on the build side of a RIGHT JOIN, the cheap
    // conjunct runs as buildJitFilter and is elided from postJoinFilter while the expensive conjunct
    // is pruned from the build scan and runs once in postJoinFilter.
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
                assertQuery("SELECT count(*) FROM t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t1.v > 15 AND geo_distance_meters(t1.lat, t1.lon, 0.0, 0.0) < 500000")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                Async Hash Join Group By workers: 4
                                  logicalJoinType: right outer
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

    // Each kind of SYMBOL index turns the copy of t0.sym = 'a' and of t0.sym IN ('a', 'b') into an
    // index scan; the covering one reads k and v from the index.
    @Test
    public void testIndexKinds() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl context = fusedContext()) {
                for (String indexKind : INDEX_KINDS) {
                    createTables("SYMBOL " + indexKind);
                    assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 3);
                    assertFusedCount(context, "t0.sym IN ('a', 'b')", "t0.sym in [a,b]", 4);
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
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 3);
                // no row of t2 matches the one row of t0 with c
                assertFusedCount(context, "t0.sym = 'c'", "t0.sym='c'", 0);
                assertFusedCount(context, "t0.sym = 'a' AND t0.v > 15", "(t0.sym='a' and 15<t0.v)", 1);
                assertQuery("SELECT t0.k, count(*) c, sum(t2.w) w" + RIGHT_JOIN + " WHERE t0.sym = 'a' ORDER BY t0.k")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withPlan("""
                                Encode sort light
                                  keys: [k]
                                    Async Hash Join Group By workers: 4
                                      logicalJoinType: right outer
                                      physicalJoinType: inner
                                      inputSwapped: true
                                      condition: t2.k=t0.k
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [k]
                                      values: [count(*),sum(t2.w)]
                                      postJoinFilter: t0.sym='a'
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
                        .withPlan("""
                                Encode sort light
                                  keys: [sym]
                                    Async Hash Join Group By workers: 4
                                      logicalJoinType: right outer
                                      physicalJoinType: inner
                                      inputSwapped: true
                                      condition: t2.k=t0.k
                                      buildStrategy: shared
                                      buildPayload: copied when the probe is large enough
                                      keys: [sym]
                                      values: [count(*),sum(t2.w)]
                                      postJoinFilter: t0.sym in [a,b]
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
    // plan, with the parallel filter on and off.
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
                            .withPlanContaining("Async Hash Join Group By", "postJoinFilter: t0.sym='s1'")
                            .withPlanNotContaining("Index forward scan")
                            .returns("count\n" + countMatches(1) + "\n");
                    assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym IN ('s1', 's3')")
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Hash Join Group By", "postJoinFilter: t0.sym in [s1,s3]")
                            .withPlanNotContaining("Index forward scan")
                            .returns("count\n" + (countMatches(1) + countMatches(3)) + "\n");
                    assertDifferential("SELECT t0.v, count(*) c, sum(t2.w) w" + RIGHT_JOIN + " WHERE t0.sym = 's2' ORDER BY t0.v", context, true);
                    assertDifferential("SELECT t0.sym, count(*) c, sum(t0.v) v" + RIGHT_JOIN + " WHERE t0.sym IN ('s0', 's4') AND t0.v < 50 ORDER BY t0.sym", context, true);
                }
            }
        });
    }

    // The fused plan qualifies only when t0 holds no more rows than the table that the join
    // preserves. When it does not, or when the fused plan is off, the ordinary plan scans t0 through
    // the copy's index scan, and keeps the conjunct after the join.
    @Test
    public void testOrdinaryPlanKeepsCopies() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            execute("CREATE TABLE t3 (k INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t3 VALUES (1, 100, '2024-01-01T00:00'), (3, 300, '2024-01-02T00:00'), (9, 900, '2024-01-03T00:00')");
            try (SqlExecutionContextImpl context = fusedContext()) {
                assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t3 ON t3.k = t0.k WHERE t0.sym = 'a'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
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
                context.setParallelHashJoinGroupByEnabled(false);
                assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE t0.sym = 'a'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                Count
                                    Hash Join Light
                                      condition: t2.k=t0.k
                                        DeferredSingleSymbolFilterPageFrame
                                            Index forward scan on: sym deferred: true
                                              filter: sym='a'
                                            Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                """)
                        .returns("count\n3\n");
            }
        });
    }

    // With the parallel filter off, the copy of any NULL-rejecting conjunct puts a serial filter over
    // the scan of t0, which the build cannot steal, and the copy of t0.sym = 'a' an index scan.
    @Test
    public void testParallelFilterOff() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                context.setParallelFilterEnabled(false);
                assertFusedCount(context, "t0.v > 15", "15<t0.v", 3);
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 3);
                assertFusedCount(context, "t0.sym = 'a' AND t0.v > 15", "(t0.sym='a' and 15<t0.v)", 1);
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
                        .withPlanContaining("Async Hash Join Group By", "postJoinFilter: t0.sym in [a,b]")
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
                        .withPlanContaining("Async Hash Join Group By", "postJoinFilter: t0.sym in [a,b]")
                        .withPlanNotContaining("Index forward scan")
                        .returns("""
                                k\tc
                                3\t1
                                """);
                assertQuery("SELECT k, c, row_number() OVER (ORDER BY k) n FROM (SELECT t0.k, count(*) c" + RIGHT_JOIN + " WHERE t0.sym = 'a') ORDER BY k")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Async Hash Join Group By", "postJoinFilter: t0.sym='a'")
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
                        .withPlanContaining("postJoinFilter: t0.sym='a'", "postJoinFilter: t0.sym='b'")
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
                    Assert.assertTrue(plan(factory, context).contains("Async Hash Join Group By"));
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
                        .withPlanContaining("Async Hash Join Group By", "physicalJoinType: inner", "countStrategy: per key", "buildJitFilter: sym='a'")
                        .withPlanNotContaining("postJoinFilter:")
                        .returns("count\n4\n");
                execute("TRUNCATE TABLE t0");
                assertFusedPlanCount(context, sql, "Async Hash Join Group By", 0);
            }
        });
    }

    // SqlOptimiser moves the copy into the sub-query of t0. The user's own filter in that sub-query
    // stays on the build, with or without an AND, and the copy goes. When the user's own filter makes
    // the index scan, or the build carries no copy, the query keeps the ordinary plan, with the copies.
    @Test
    public void testSubQueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables("SYMBOL INDEX");
            try (SqlExecutionContextImpl context = fusedContext()) {
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'", "postJoinFilter: t0.sym='a'", 3);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT k, sym FROM t0) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'", "postJoinFilter: t0.sym='a'", 3);
                assertFusedPlanCount(context, "WITH c AS (SELECT * FROM t0) SELECT count(*) FROM c RIGHT JOIN t2 ON t2.k = c.k WHERE c.sym = 'a'", "postJoinFilter: c.sym='a'", 3);
                assertQuery("SELECT count(*) FROM (SELECT * FROM t0 WHERE v > 15) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                Async Hash Join Group By workers: 4
                                  logicalJoinType: right outer
                                  physicalJoinType: inner
                                  inputSwapped: true
                                  condition: t2.k=t0.k
                                  buildStrategy: shared
                                  buildPayload: copied when the probe is large enough
                                  aggregation: scalar
                                  values: [count(*)]
                                  postJoinFilter: t0.sym='a'
                                  buildJitFilter: 15<v
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                                    Build
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t0
                                """)
                        .returns("count\n1\n");
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0 WHERE v > 15 AND k > 0) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'",
                        "buildJitFilter: (15<v and 0<k)", 1);
                assertFusedPlanCount(context, "SELECT count(*) FROM (SELECT * FROM t0 WHERE starts_with(sym, 'a')) t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'",
                        "buildFilter: starts_with(sym,'a')", 3);
                assertQuery("SELECT count(*) FROM (SELECT * FROM t0 WHERE sym = 'a') t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a'")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                Count
                                    Hash Join Light
                                      condition: t2.k=t0.k
                                        DeferredSingleSymbolFilterPageFrame
                                            Index forward scan on: sym deferred: true
                                              filter: sym='a'
                                            Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                """)
                        .returns("count\n3\n");
                // The build without the copy of t0.v > 15 still scans the index, so the query keeps the
                // ordinary plan, and the copy filters the index scan again.
                assertQuery("SELECT count(*) FROM (SELECT * FROM t0 WHERE sym = 'a') t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.v > 15")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                Count
                                    Hash Join Light
                                      condition: t2.k=t0.k
                                        SelectedRecord
                                            PageFrame
                                                Index forward scan on: sym deferred: true
                                                  symbolFilter: sym='a'
                                                  filter: 15<v
                                                Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                """)
                        .returns("count\n1\n");
                // An INNER join takes no copy, so its index scan keeps the ordinary plan.
                assertQuery("SELECT count(*) FROM t0 JOIN t2 ON t2.k = t0.k WHERE t0.sym = 'a' AND starts_with(t0.sym, 'a')")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                Count
                                    Hash Join Light
                                      condition: t2.k=t0.k
                                        PageFrame
                                            Index forward scan on: sym deferred: true
                                              symbolFilter: sym='a'
                                              filter: starts_with(sym,'a')
                                            Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                """)
                        .returns("count\n3\n");
            }
        });
    }

    // The build without the copy is the plain scan of t0 on every table layout.
    @Test
    public void testTableLayouts() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl context = fusedContext()) {
                // WAL
                createT2();
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t0 VALUES " + T0_ROWS);
                drainWalQueue();
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 3);
                execute("DROP TABLE t0");

                // Parquet partitions, the last one native
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t0 VALUES " + T0_ROWS);
                execute("ALTER TABLE t0 CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 3);
                execute("DROP TABLE t0");

                // not partitioned
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP)");
                execute("INSERT INTO t0 VALUES " + T0_ROWS);
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 3);
                execute("DROP TABLE t0");

                // sym added after the first three rows, which read NULL from its column top; of the
                // two rows with 'a', only k 4 finds a row of t2
                execute("CREATE TABLE t0 (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t0 VALUES (1, 10, '2024-01-01T00:00'), (2, 20, '2024-01-01T01:00'), (3, 30, '2024-01-02T00:00')");
                execute("ALTER TABLE t0 ADD COLUMN sym SYMBOL INDEX");
                execute("INSERT INTO t0 (k, v, ts, sym) VALUES (4, 40, '2024-01-02T01:00', 'a'), (5, 50, '2024-01-03T00:00', 'a')");
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 1);
                execute("DROP TABLE t0");

                // empty, and every sym NULL
                execute("CREATE TABLE t0 (k INT, sym SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 0);
                execute("INSERT INTO t0 VALUES (1, null, 10, '2024-01-01T00:00'), (3, null, 30, '2024-01-02T00:00')");
                assertFusedCount(context, "t0.sym = 'a'", "t0.sym='a'", 0);
                assertFusedCount(context, "t0.sym IN ('a', 'b')", "t0.sym in [a,b]", 0);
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

    private void assertFusedCount(SqlExecutionContextImpl context, String where, String postJoinFilter, long count) throws Exception {
        assertQuery("SELECT count(*)" + RIGHT_JOIN + " WHERE " + where)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlan(FUSED_COUNT_PLAN.formatted(postJoinFilter))
                .returns("count\n" + count + "\n");
    }

    private void assertFusedPlanCount(SqlExecutionContextImpl context, String sql, String planFragment, long count) throws Exception {
        assertQuery(sql)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Async Hash Join Group By", planFragment)
                .withPlanNotContaining("Index forward scan")
                .returns("count\n" + count + "\n");
    }
}
