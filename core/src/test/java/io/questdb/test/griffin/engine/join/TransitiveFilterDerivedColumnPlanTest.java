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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that {@code SqlOptimiser.mayBeTimestampPrecisionMismatch()} resolves column types
 * recursively across derived sub-queries (GROUP BY aggregates, SAMPLE BY, window expressions,
 * multi-level virtual projections, and set operations) so same-precision TIMESTAMP / TIMESTAMP_NS
 * joins and non-timestamp aggregate/window joins keep transitive constant filter push-down
 * (including Interval forward scans on partitioned slaves), while mixed TIMESTAMP / TIMESTAMP_NS
 * joins and genuinely unknown expressions stay fail-closed.
 */
public class TransitiveFilterDerivedColumnPlanTest extends AbstractCairoTest {

    @Test
    public void testBindVariableSubqueryAndNestedWindowContextSafety() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();

            // Bind variable inside virtual expression stays fail-closed without mutating bind type
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, dateadd('h', $1, ts) AS ts FROM events" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T01:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\n");
            bindVariableService.clear();

            // Scalar sub-query inside virtual expression stays fail-closed without side effects
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, CASE WHEN ts = (SELECT max(ts) FROM events WHERE sym = 'TARGET') THEN ts ELSE ts END AS ts FROM events WHERE sym = 'TARGET'" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // Sub-query containing a GROUP BY join nested inside a window function argument:
            // pushing/popping WindowContext preserves the outer window context while typing the
            // inner GROUP BY column cleanly with an empty WindowContext.
            assertQuery(
                    "SELECT max(CASE WHEN x = (" +
                            "SELECT count() FROM (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                            "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'" +
                            ") THEN 1 ELSE 0 END) OVER () AS m FROM long_sequence(2)"
            )
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("m\n1\n1\n");
        });
    }

    @Test
    public void testComputedColumnTypeMemoIsLinearOnDiamondDagAndResetsCapacity() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();

            // Each level computes 2 columns (t1, t2) that both read (t1, t2) from the level below.
            // Without per-type-query memoisation, d levels would parse O(2^d) expressions.
            final int depth = 14;
            final StringBuilder sql = new StringBuilder();
            sql.append("SELECT a.t1, b.px FROM (");
            for (int i = 0; i < depth; i++) {
                sql.append("SELECT case when t1 = t2 then t1 else t2 end AS t1, ")
                        .append("case when t1 = t2 then t2 else t1 end AS t2 FROM (");
            }
            sql.append("SELECT ts AS t1, ts AS t2 FROM events");
            for (int i = 0; i < depth; i++) {
                sql.append(')');
            }
            sql.append(") a JOIN quotes b ON a.t1 = b.ts WHERE a.t1 = '2024-02-20T00:00:00.000000Z'");
            final String query = sql.toString();

            try (ComputedTypeCompiler compiler = new ComputedTypeCompiler(engine)) {
                final long parsesBefore = compiler.getComputedColumnTypeParses();
                final long setOpCallsBefore = compiler.getSetOperationColumnTypeCalls();
                final long virtualCallsBefore = compiler.getVirtualColumnTypeCalls();
                try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertNotNull(factory);
                }
                final long parses = compiler.getComputedColumnTypeParses() - parsesBefore;
                // 1 column at top + 2 columns at each of (depth - 1) lower levels = 2 * depth - 1
                Assert.assertEquals("expected linear parses across diamond DAG", 2L * depth - 1, parses);
                // Must not perturb existing set-operation counters
                Assert.assertEquals(0, compiler.getSetOperationColumnTypeCalls() - setOpCallsBefore);
                Assert.assertEquals(0, compiler.getVirtualColumnTypeCalls() - virtualCallsBefore);
                // Memo grew past 16 entries (27 entries for depth=14) and must reset back to 16 on exit
                Assert.assertEquals(16, compiler.getComputedColumnTypesCapacity());
                Assert.assertEquals(16, compiler.getComputedColumnTypeModelsCapacity());
                Assert.assertEquals(16, compiler.getComputedUnionColumnTypesCapacity());
                Assert.assertEquals(16, compiler.getComputedUnionColumnTypeModelsCapacity());
            }

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "Interval forward scan on: quotes",
                            "intervals: [(\"2024-02-20T00:00:00.000000Z\",\"2024-02-20T00:00:00.000000Z\")]"
                    )
                    .returns("t1\tpx\n2024-02-20T00:00:00.000000Z\t200.0\n");
        });
    }

    @Test
    public void testMixedTimestampPrecisionStillBlockedAcrossDerivedColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();
            createTimestampNsFixtures();

            final String expected = "sym\tpx\nTARGET\t200.0\n";
            // 2024-02-20T00:00:00.000000Z in microseconds
            final long epochMicros = MicrosFormatUtils.parseTimestamp("2024-02-20T00:00:00.000000Z");

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);

                // GROUP BY max(ts) (TIMESTAMP) JOIN quotes_ns (TIMESTAMP_NS) with numeric epoch literal
                assertQuery(
                        "SELECT a.sym, b.px FROM (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                                "JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Interval forward scan on: quotes_ns")
                        .returns(expected);

                // LEFT JOIN GROUP BY mixed precision with numeric epoch literal
                assertQuery(
                        "SELECT a.sym, b.px FROM (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                                "LEFT JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Interval forward scan on: quotes_ns")
                        .returns(expected);

                // SAMPLE BY 1d (TIMESTAMP) JOIN quotes_ns (TIMESTAMP_NS) with numeric epoch literal
                assertQuery(
                        "SELECT a.c, b.px FROM (SELECT ts, count() AS c FROM events SAMPLE BY 1d) a " +
                                "JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Interval forward scan on: quotes_ns")
                        .returns("c\tpx\n1\t200.0\n");

                // Window max(ts) OVER (TIMESTAMP) JOIN quotes_ns (TIMESTAMP_NS) with numeric epoch literal
                assertQuery(
                        "SELECT a.sym, b.px FROM (SELECT sym, max(ts) OVER (PARTITION BY sym) AS ts FROM events) a " +
                                "JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Interval forward scan on: quotes_ns")
                        .returns(expected);

                // 2-level virtual dateadd (TIMESTAMP) JOIN quotes_ns (TIMESTAMP_NS) with numeric epoch literal
                assertQuery(
                        "SELECT a.sym, b.px FROM (" +
                                "SELECT sym, dateadd('h', 1, ts2) AS ts FROM (SELECT sym, dateadd('h', -1, ts) AS ts2 FROM events)" +
                                ") a JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Interval forward scan on: quotes_ns")
                        .returns(expected);

                // UNION ALL of GROUP BY (TIMESTAMP) JOIN quotes_ns (TIMESTAMP_NS) with numeric epoch literal
                assertQuery(
                        "SELECT a.sym, b.px FROM (" +
                                "SELECT sym, max(ts) AS ts FROM events GROUP BY sym " +
                                "UNION ALL " +
                                "SELECT sym, min(ts) AS ts FROM events WHERE sym = 'E1' GROUP BY sym" +
                                ") a JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Interval forward scan on: quotes_ns")
                        .returns(expected);

                // LONG bind variable ($1) on mixed-precision GROUP BY join
                bindVariableService.clear();
                bindVariableService.setLong(0, epochMicros);
                assertQuery(
                        "SELECT a.sym, b.px FROM (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                                "JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = $1"
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Hash\n            PageFrame\n                Row forward scan\n                Frame forward scan on: quotes_ns")
                        .withPlanNotContaining("Interval forward scan on: quotes_ns")
                        .returns(expected);
                bindVariableService.clear();
            }

            // Uncast sub-microsecond ISO string on TIMESTAMP joined to derived TIMESTAMP_NS GROUP BY:
            // pushing the literal onto the TIMESTAMP_NS GROUP BY slave would reject .000000000Z and lose the row
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            assertQuery(
                    "SELECT a.sym, b.sym AS qsym FROM events a " +
                            "JOIN (SELECT sym, max(ts) AS ts FROM quotes_ns GROUP BY sym) b ON a.ts = b.ts " +
                            "WHERE a.ts = '2024-02-20T00:00:00.000000001Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash\n            GroupBy")
                    .returns("sym\tqsym\nTARGET\tS2\n");

            // UNION ALL starting with untyped NULL widened to TIMESTAMP joined to TIMESTAMP_NS
            // with out-of-range constant must not push onto TIMESTAMP_NS
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, NULL AS ts FROM events " +
                            "UNION ALL " +
                            "SELECT sym, max(ts) AS ts FROM events GROUP BY sym" +
                            ") a JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = '2500-01-01T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Interval forward scan on: quotes_ns")
                    .returns("sym\tpx\n");

            // Mixed-precision UNION ALL (TIMESTAMP + TIMESTAMP_NS widens to TIMESTAMP_NS) joined to
            // TIMESTAMP quotes with a nanosecond epoch literal: without widening across the union
            // head, branch 1 (TIMESTAMP) would make quotes look same-precision and pushing the
            // nanosecond literal onto quotes (micros -> year ~56,000) would lose the matching row.
            final long epochNanos = epochMicros * 1000L;
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, ts FROM events WHERE sym = 'E1' " +
                            "UNION ALL " +
                            "SELECT sym, ts FROM quotes_ns" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = " + epochNanos
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash\n            PageFrame\n                Row forward scan\n                Frame forward scan on: quotes")
                    .withPlanNotContaining("Interval forward scan on: quotes\n")
                    .returns("sym\tpx\nS2\t200.0\n");
        });
    }

    @Test
    public void testNonTimestampAggregateAndWindowPlans() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g1 (k LONG, v LONG, s SYMBOL)");
            execute("INSERT INTO g1 VALUES (1, 10, 'S1'), (2, 42, 'S2'), (2, 42, 'S2'), (3, 99, 'S3')");
            execute("CREATE TABLE g2 (k LONG, v LONG, s SYMBOL)");
            execute("INSERT INTO g2 VALUES (1, 10, 'S1'), (2, 42, 'S2'), (2, 42, 'S2'), (3, 99, 'S3')");

            // Two non-timestamp GROUP BY sub-queries joined on max(v): slave must receive Filter filter: mv=42
            final String groupByMaxSql = "SELECT a.k, b.mv FROM " +
                    "(SELECT k, max(v) AS mv FROM g1 GROUP BY k) a " +
                    "JOIN (SELECT k, max(v) AS mv FROM g2 GROUP BY k) b ON a.mv = b.mv WHERE a.mv = 42";
            assertQuery(groupByMaxSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.mv=a.mv
                                    Filter filter: mv=42
                                        Async Group By workers: 1
                                          keys: [k]
                                          values: [max(v)]
                                          filter: null
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: g1
                                    Hash
                                        Filter filter: mv=42
                                            Async Group By workers: 1
                                              keys: [k]
                                              values: [max(v)]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: g2
                            """);
            assertQuery(groupByMaxSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tmv\n2\t42\n");

            // Two non-timestamp GROUP BY sub-queries joined on count(*): slave must receive Filter filter: c=2
            final String groupByCountSql = "SELECT a.k, b.c FROM " +
                    "(SELECT k, count(*) AS c FROM g1 GROUP BY k) a " +
                    "JOIN (SELECT k, count(*) AS c FROM g2 GROUP BY k) b ON a.c = b.c WHERE a.c = 2";
            assertQuery(groupByCountSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.c=a.c
                                    Filter filter: c=2
                                        Async Group By workers: 1
                                          keys: [k]
                                          values: [count(*)]
                                          filter: null
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: g1
                                    Hash
                                        Filter filter: c=2
                                            Async Group By workers: 1
                                              keys: [k]
                                              values: [count(*)]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: g2
                            """);
            assertQuery(groupByCountSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tc\n2\t2\n");

            // Regex operator (~) on two GROUP BY sub-queries joined on first(s): slave must receive regex filter
            final String regexSql = "SELECT a.k, b.s FROM " +
                    "(SELECT k, first(s) AS s FROM g1 GROUP BY k) a " +
                    "JOIN (SELECT k, first(s) AS s FROM g2 GROUP BY k) b ON a.s = b.s WHERE a.s ~ '^S2$'";
            assertQuery(regexSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.s=a.s
                                  symbolKeyJoin: true
                                    Filter filter: s ~ ^S2$
                                        Async Group By workers: 1
                                          keys: [k]
                                          values: [first(s)]
                                          filter: null
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: g1
                                    Hash
                                        Filter filter: s ~ ^S2$
                                            Async Group By workers: 1
                                              keys: [k]
                                              values: [first(s)]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: g2
                            """);
            assertQuery(regexSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\ts\n2\tS2\n");

            // Two non-timestamp WINDOW sub-queries joined on row_number(): slave must receive Filter filter: rn=2
            final String windowRnSql = "SELECT a.k, b.rn FROM " +
                    "(SELECT k, row_number() OVER (ORDER BY k) AS rn FROM g1) a " +
                    "JOIN (SELECT k, row_number() OVER (ORDER BY k) AS rn FROM g2) b ON a.rn = b.rn WHERE a.rn = 2";
            assertQuery(windowRnSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.rn=a.rn
                                    Filter filter: rn=2
                                        CachedWindowLight
                                          orderedFunctions: [[k] => [row_number()]]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: g1
                                    Hash
                                        Filter filter: rn=2
                                            CachedWindowLight
                                              orderedFunctions: [[k] => [row_number()]]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: g2
                            """);
            assertQuery(windowRnSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\trn\n2\t2\n");
        });
    }

    @Test
    public void testSamePrecisionGroupByAggregatePlans() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();

            // Exact full SQL plan check: GROUP BY max(ts) pushes Interval forward scan onto quotes
            final String groupByMaxSql = "SELECT a.sym, b.px FROM " +
                    "(SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                    "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'";
            assertQuery(groupByMaxSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    Filter filter: 2024-02-20T00:00:00.000000Z=ts
                                        GroupBy vectorized: true workers: 1
                                          keys: [sym]
                                          values: [max_designated(ts)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: events
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: quotes
                                              intervals: [("2024-02-20T00:00:00.000000Z","2024-02-20T00:00:00.000000Z")]
                            """);
            assertQuery(groupByMaxSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // LEFT JOIN + GROUP BY
            final String leftJoinSql = "SELECT a.sym, b.px FROM " +
                    "(SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                    "LEFT JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'";
            assertQuery(leftJoinSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Left Outer Join Light
                                  condition: b.ts=a.ts
                                    Filter filter: 2024-02-20T00:00:00.000000Z=ts
                                        GroupBy vectorized: true workers: 1
                                          keys: [sym]
                                          values: [max_designated(ts)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: events
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: quotes
                                              intervals: [("2024-02-20T00:00:00.000000Z","2024-02-20T00:00:00.000000Z")]
                            """);
            assertQuery(leftJoinSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // CTE + GROUP BY
            assertQuery(
                    "WITH a AS (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) " +
                            "SELECT a.sym, b.px FROM a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // Other timestamp-preserving aggregates: min, first, last, first_not_null, last_not_null, arg_max
            final String[] aggExprs = {
                    "min(ts)",
                    "first(ts)",
                    "last(ts)",
                    "first_not_null(ts)",
                    "last_not_null(ts)",
                    "arg_max(ts, v)"
            };
            for (String agg : aggExprs) {
                assertQuery(
                        "SELECT a.sym, b.px FROM (SELECT sym, " + agg + " AS ts FROM events GROUP BY sym) a " +
                                "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Interval forward scan on: quotes")
                        .returns("sym\tpx\nTARGET\t200.0\n");
            }

            // Explicit ::TIMESTAMP cast literal
            assertQuery(
                    "SELECT a.sym, b.px FROM (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                            "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'::TIMESTAMP"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // Prepared bind variable ($1)
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-02-20T00:00:00.000000Z"));
            assertQuery(
                    "SELECT a.sym, b.px FROM (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) a " +
                            "JOIN quotes b ON a.ts = b.ts WHERE a.ts = $1"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");
            bindVariableService.clear();

            // Reverse join direction: base table joined to GROUP BY slave pushes filter onto GROUP BY slave
            assertQuery(
                    "SELECT b.sym, a.px FROM quotes a " +
                            "JOIN (SELECT sym, max(ts) AS ts FROM events GROUP BY sym) b ON a.ts = b.ts " +
                            "WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining(
                            "Interval forward scan on: quotes",
                            "Hash\n            Filter filter: 2024-02-20T00:00:00.000000Z=ts\n                GroupBy"
                    )
                    .returns("sym\tpx\nTARGET\t200.0\n");
        });
    }

    @Test
    public void testSamePrecisionMultiLevelVirtualAndUnionPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();

            // Exact full SQL plan check: 2-level dateadd virtual sub-query pushes Interval forward scan onto quotes
            final String twoLevelVirtualSql = "SELECT a.sym, b.px FROM (" +
                    "SELECT sym, dateadd('h', 1, ts2) AS ts FROM (" +
                    "SELECT sym, dateadd('h', -1, ts) AS ts2 FROM events" +
                    ")) a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'";
            assertQuery(twoLevelVirtualSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    VirtualRecord
                                      functions: [sym,dateadd('h',1,ts2)]
                                        VirtualRecord
                                          functions: [sym,dateadd('h',-1,ts)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: events
                                                  intervals: [("2024-02-20T00:00:00.000000Z","2024-02-20T00:00:00.000000Z")]
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: quotes
                                              intervals: [("2024-02-20T00:00:00.000000Z","2024-02-20T00:00:00.000000Z")]
                            """);
            assertQuery(twoLevelVirtualSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // 3-level nested virtual (dateadd over timestamp_floor over dateadd)
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, dateadd('s', 0, ts3) AS ts FROM (" +
                            "SELECT sym, timestamp_floor('1d', ts2) AS ts3 FROM (" +
                            "SELECT sym, dateadd('s', 0, ts) AS ts2 FROM events" +
                            "))) a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // Virtual expression wrapping a GROUP BY aggregate
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, dateadd('s', 0, max(ts)) AS ts FROM events GROUP BY sym" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // UNION ALL of two GROUP BY sub-queries
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, max(ts) AS ts FROM events GROUP BY sym " +
                            "UNION ALL " +
                            "SELECT sym, min(ts) AS ts FROM events WHERE sym = 'E1' GROUP BY sym" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // UNION ALL of two 2-level virtual sub-queries
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, dateadd('h', 1, ts2) AS ts FROM (SELECT sym, dateadd('h', -1, ts) AS ts2 FROM events) " +
                            "UNION ALL " +
                            "SELECT sym, dateadd('m', 1, ts2) AS ts FROM (SELECT sym, dateadd('m', -1, ts) AS ts2 FROM events WHERE sym = 'E1')" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");
        });
    }

    @Test
    public void testSamePrecisionSampleByAndViewPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();
            execute("CREATE VIEW v AS (SELECT a.ts, a.c, b.px FROM (SELECT ts, count() AS c FROM events SAMPLE BY 1d) a JOIN quotes b ON a.ts = b.ts)");

            // Exact full SQL plan check: VIEW over SAMPLE BY 1d join with outer WHERE ts = '2024-02-20'
            final String viewSql = "SELECT * FROM v WHERE ts = '2024-02-20'";
            assertQuery(viewSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    Filter filter: 2024-02-20T00:00:00.000000Z=ts
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('1d',ts)]
                                          values: [count(*)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: events
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: quotes
                                              intervals: [("2024-02-20T00:00:00.000000Z","2024-02-20T00:00:00.000000Z")]
                            """);
            assertQuery(viewSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("ts\tc\tpx\n2024-02-20T00:00:00.000000Z\t1\t200.0\n");

            // View with bind variable
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-02-20T00:00:00.000000Z"));
            assertQuery("SELECT * FROM v WHERE ts = $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("ts\tc\tpx\n2024-02-20T00:00:00.000000Z\t1\t200.0\n");
            bindVariableService.clear();

            // Direct SAMPLE BY 1d join
            assertQuery(
                    "SELECT a.ts, a.c, b.px FROM (SELECT ts, count() AS c FROM events SAMPLE BY 1d) a " +
                            "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("ts\tc\tpx\n2024-02-20T00:00:00.000000Z\t1\t200.0\n");

            // SAMPLE BY with FILL(NULL)
            assertQuery(
                    "SELECT a.ts, a.c, b.px FROM (SELECT ts, count() AS c FROM events SAMPLE BY 1d FILL(NULL)) a " +
                            "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By Fill", "Interval forward scan on: quotes")
                    .returns("ts\tc\tpx\n2024-02-20T00:00:00.000000Z\t1\t200.0\n");

            // Outer WHERE over SAMPLE BY join sub-query
            assertQuery(
                    "SELECT * FROM (SELECT a.ts, a.c, b.px FROM (SELECT ts, count() AS c FROM events SAMPLE BY 1d) a " +
                            "JOIN quotes b ON a.ts = b.ts) WHERE ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("ts\tc\tpx\n2024-02-20T00:00:00.000000Z\t1\t200.0\n");
        });
    }

    @Test
    public void testSamePrecisionTimestampNsPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampNsFixtures();
            execute("CREATE VIEW v_ns AS (SELECT a.ts, a.c, b.px FROM (SELECT ts, count() AS c FROM events_ns SAMPLE BY 1d) a JOIN quotes_ns b ON a.ts = b.ts)");

            // Exact full SQL plan check: TIMESTAMP_NS GROUP BY max(ts)
            final String nsGroupBySql = "SELECT a.sym, b.px FROM " +
                    "(SELECT sym, max(ts) AS ts FROM events_ns GROUP BY sym) a " +
                    "JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000000Z'";
            assertQuery(nsGroupBySql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    Filter filter: 2024-02-20T00:00:00.000000000Z=ts
                                        GroupBy vectorized: true workers: 1
                                          keys: [sym]
                                          values: [max_designated(ts)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: events_ns
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: quotes_ns
                                              intervals: [("2024-02-20T00:00:00.000000000Z","2024-02-20T00:00:00.000000000Z")]
                            """);
            assertQuery(nsGroupBySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // TIMESTAMP_NS SAMPLE BY 1d, VIEW, WINDOW, 2-level virtual
            assertQuery(
                    "SELECT a.ts, a.c, b.px FROM (SELECT ts, count() AS c FROM events_ns SAMPLE BY 1d) a " +
                            "JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: quotes_ns")
                    .returns("ts\tc\tpx\n2024-02-20T00:00:00.000000000Z\t1\t200.0\n");

            assertQuery("SELECT * FROM v_ns WHERE ts = '2024-02-20'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: quotes_ns")
                    .returns("ts\tc\tpx\n2024-02-20T00:00:00.000000000Z\t1\t200.0\n");

            assertQuery(
                    "SELECT a.sym, b.px FROM (SELECT sym, max(ts) OVER (PARTITION BY sym) AS ts FROM events_ns) a " +
                            "JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes_ns")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, dateadd('h', 1, ts2) AS ts FROM (SELECT sym, dateadd('h', -1, ts) AS ts2 FROM events_ns)" +
                            ") a JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes_ns")
                    .returns("sym\tpx\nTARGET\t200.0\n");
        });
    }

    @Test
    public void testSamePrecisionWindowFunctionPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();

            // Exact full SQL plan check: Window max(ts) OVER (PARTITION BY sym)
            final String windowMaxSql = "SELECT a.sym, b.px FROM " +
                    "(SELECT sym, max(ts) OVER (PARTITION BY sym) AS ts FROM events) a " +
                    "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'";
            assertQuery(windowMaxSql)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    Filter filter: 2024-02-20T00:00:00.000000Z=ts
                                        CachedWindowLight
                                          unorderedFunctions: [max(ts) over (partition by [sym])]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: events
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: quotes
                                              intervals: [("2024-02-20T00:00:00.000000Z","2024-02-20T00:00:00.000000Z")]
                            """);
            assertQuery(windowMaxSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // min, first_value, last_value, nth_value
            final String[] windowExprs = {
                    "min(ts) OVER (PARTITION BY sym)",
                    "first_value(ts) OVER (PARTITION BY sym ORDER BY ts)",
                    "last_value(ts) OVER (PARTITION BY sym ORDER BY ts)",
                    "nth_value(ts, 1) OVER (PARTITION BY sym ORDER BY ts)"
            };
            for (String win : windowExprs) {
                assertQuery(
                        "SELECT a.sym, b.px FROM (SELECT sym, " + win + " AS ts FROM events) a " +
                                "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
                )
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Interval forward scan on: quotes")
                        .returns("sym\tpx\nTARGET\t200.0\n");
            }

            // lag() and lead() (which allocate a buffer in newInstance() that must be freed with zero leak)
            assertQuery(
                    "SELECT a.sym, b.px FROM (SELECT sym, lag(ts) OVER (ORDER BY ts) AS ts FROM events) a " +
                            "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nE2\t200.0\n");

            assertQuery(
                    "SELECT a.sym, b.px FROM (SELECT sym, lead(ts) OVER (ORDER BY ts) AS ts FROM events) a " +
                            "JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nE1\t200.0\n");

            // Nested WINDOW over GROUP BY
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, max(ts) OVER (PARTITION BY sym) AS ts FROM (" +
                            "SELECT sym, max(ts) AS ts FROM events GROUP BY sym" +
                            ")) a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // Nested WINDOW over WINDOW
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT sym, max(ts2) OVER (PARTITION BY sym) AS ts FROM (" +
                            "SELECT sym, min(ts) OVER (PARTITION BY sym) AS ts2 FROM events" +
                            ")) a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");
        });
    }

    @Test
    public void testSamePrecisionWindowJoinAndHorizonJoinPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTimestampFixtures();
            createTimestampNsFixtures();

            // WINDOW JOIN aggregate column (TIMESTAMP) joined to quotes (TIMESTAMP)
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT e.sym, max(q.ts) AS ts FROM events e " +
                            "WINDOW JOIN quotes q RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // HORIZON JOIN aggregate column (TIMESTAMP) joined to quotes (TIMESTAMP)
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT e.sym, max(q.ts) AS ts FROM events e " +
                            "HORIZON JOIN quotes q LIST (0s) AS h GROUP BY e.sym" +
                            ") a JOIN quotes b ON a.ts = b.ts WHERE a.ts = '2024-02-20T00:00:00.000000Z'"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: quotes")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // Mixed precision: WINDOW JOIN (TIMESTAMP) joined to quotes_ns (TIMESTAMP_NS) stays blocked
            final long epochMicros = MicrosFormatUtils.parseTimestamp("2024-02-20T00:00:00.000000Z");
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT e.sym, max(q.ts) AS ts FROM events e " +
                            "WINDOW JOIN quotes q RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING" +
                            ") a JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Interval forward scan on: quotes_ns")
                    .returns("sym\tpx\nTARGET\t200.0\n");

            // Mixed precision: HORIZON JOIN (TIMESTAMP) joined to quotes_ns (TIMESTAMP_NS) stays blocked
            assertQuery(
                    "SELECT a.sym, b.px FROM (" +
                            "SELECT e.sym, max(q.ts) AS ts FROM events e " +
                            "HORIZON JOIN quotes q LIST (0s) AS h GROUP BY e.sym" +
                            ") a JOIN quotes_ns b ON a.ts = b.ts WHERE a.ts = " + epochMicros
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Interval forward scan on: quotes_ns")
                    .returns("sym\tpx\nTARGET\t200.0\n");
        });
    }

    private static void createTimestampFixtures() throws Exception {
        execute("CREATE TABLE quotes (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute(
                "INSERT INTO quotes VALUES " +
                        "('S1', 100.0, '2024-02-19T00:00:00.000000Z'), " +
                        "('S2', 200.0, '2024-02-20T00:00:00.000000Z'), " +
                        "('S3', 300.0, '2024-02-21T00:00:00.000000Z')"
        );
        execute("CREATE TABLE events (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute(
                "INSERT INTO events VALUES " +
                        "('E1', 1.0, '2024-02-19T00:00:00.000000Z'), " +
                        "('TARGET', 2.0, '2024-02-20T00:00:00.000000Z'), " +
                        "('E2', 3.0, '2024-02-21T00:00:00.000000Z')"
        );
    }

    private static void createTimestampNsFixtures() throws Exception {
        execute("CREATE TABLE quotes_ns (sym SYMBOL, px DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
        execute(
                "INSERT INTO quotes_ns VALUES " +
                        "('S1', 100.0, '2024-02-19T00:00:00.000000000Z'), " +
                        "('S2', 200.0, '2024-02-20T00:00:00.000000000Z'), " +
                        "('S3', 300.0, '2024-02-21T00:00:00.000000000Z')"
        );
        execute("CREATE TABLE events_ns (sym SYMBOL, v DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
        execute(
                "INSERT INTO events_ns VALUES " +
                        "('E1', 1.0, '2024-02-19T00:00:00.000000000Z'), " +
                        "('TARGET', 2.0, '2024-02-20T00:00:00.000000000Z'), " +
                        "('E2', 3.0, '2024-02-21T00:00:00.000000000Z')"
        );
    }

    private static class ComputedTypeCompiler extends SqlCompilerImpl {
        ComputedTypeCompiler(CairoEngine engine) {
            super(engine);
        }

        int getComputedColumnTypeModelsCapacity() {
            return optimiser.getComputedColumnTypeModelsCapacityForTesting();
        }

        long getComputedColumnTypeParses() {
            return optimiser.getComputedColumnTypeParsesForTesting();
        }

        int getComputedColumnTypesCapacity() {
            return optimiser.getComputedColumnTypesCapacityForTesting();
        }

        int getComputedUnionColumnTypeModelsCapacity() {
            return optimiser.getComputedUnionColumnTypeModelsCapacityForTesting();
        }

        int getComputedUnionColumnTypesCapacity() {
            return optimiser.getComputedUnionColumnTypesCapacityForTesting();
        }

        long getSetOperationColumnTypeCalls() {
            return optimiser.getSetOperationColumnTypeCallsForTesting();
        }

        long getVirtualColumnTypeCalls() {
            return optimiser.getVirtualColumnTypeCallsForTesting();
        }
    }
}
