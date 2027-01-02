/*******************************************************************************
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

package io.questdb.test.griffin.fuzz;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinGroupByBuildChoiceRecordCursorFactory;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Locks in the two factory-shape predicates the query fuzzer's swallow oracle
 * relies on to decide when a fired-but-not-surfaced fault is legitimate.
 * <p>
 * {@link QueryRunner#factoryHasEarlyExitGroupBy} recognises a
 * {@code count_distinct} over a constant, which compiles to the serial
 * {@link GroupByNotKeyedRecordCursorFactory} with an early-exit cursor that
 * stops at the first matching row; under the eager parallel filter beneath it a
 * fired {@code test_fault()} can land on a discarded frame, so the oracle must
 * tolerate the shape rather than report it as a swallowed error.
 * <p>
 * {@link QueryRunner#factoryHasBlockingAggregation} recognises the opposite: a
 * {@code count()} / {@code sum()} / keyed or non-keyed {@code GROUP BY} that
 * drains every frame before a downstream {@code LIMIT} can apply. A fault fired
 * under such an aggregate is always pulled and must surface, so the oracle must
 * NOT tolerate a swallow there even though the SQL text carries a {@code LIMIT}.
 */
public class EarlyExitGroupByDetectionTest extends AbstractCairoTest {

    @Test
    public void testBlockingAggregationDetection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, s VARCHAR, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT rnd_symbol('a','b'), rnd_varchar(1, 4, 1), x, " +
                    "timestamp_sequence(0, 1000000L) FROM long_sequence(10)");

            // A LIMIT over a blocking aggregate does not stop the scan: the aggregate
            // drains every frame before the LIMIT can apply, so a fault fired on any
            // frame must surface. count(*) routes to CountRecordCursorFactory; the
            // keyless and keyed aggregates route to the async group bys; count_distinct
            // over a column is a non-early-exit aggregate. All are blocking.
            assertBlockingAggregation("SELECT count(*) FROM t WHERE l > 0 LIMIT 5", true);
            assertBlockingAggregation("SELECT sum(l) FROM t WHERE l > 0 LIMIT 5", true);
            assertBlockingAggregation("SELECT avg(l) FROM t WHERE l > 0 LIMIT 1", true);
            assertBlockingAggregation("SELECT sym, count() FROM t WHERE l > 0 GROUP BY sym LIMIT 5", true);
            assertBlockingAggregation("SELECT count_distinct(s) FROM t WHERE l > 0 LIMIT 5", true);

            // An early-exit non-keyed group by (count_distinct over a constant) stops
            // before draining, so it is not blocking -- the swallow oracle tolerates it
            // through factoryHasEarlyExitGroupBy instead.
            assertBlockingAggregation("SELECT count_distinct('B') FROM t WHERE l > 0 LIMIT 5", false);

            // Streaming consumers a LIMIT genuinely stops early are not blocking: a
            // window function and a bare projection both abandon the eager scan once
            // the LIMIT is met, so a fault on a discarded frame is legitimate.
            assertBlockingAggregation("SELECT l, max(l) OVER (ORDER BY ts) FROM t WHERE l > 0 LIMIT 5", false);
            assertBlockingAggregation("SELECT * FROM t WHERE l > 0 LIMIT 5", false);
        });
    }

    @Test
    public void testCountDistinctConstantIsEarlyExit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, s VARCHAR, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT rnd_symbol('a','b'), rnd_varchar(1, 4, 1), x, " +
                    "timestamp_sequence(0, 1000000L) FROM long_sequence(10)");

            // count_distinct over a string constant routes to the serial non-keyed
            // group by with an early-exit cursor, with and without a filter.
            assertEarlyExit("SELECT count_distinct('B') FROM t", true);
            assertEarlyExit("SELECT count_distinct('B') FROM t WHERE l > 0", true);

            // A long constant has no early exit; count(*) is not a count_distinct.
            assertEarlyExit("SELECT count_distinct(10) FROM t", false);
            assertEarlyExit("SELECT count(*) FROM t WHERE l > 0", false);
            assertEarlyExit("SELECT count_distinct(s) FROM t WHERE l > 0", false);
        });
    }

    @Test
    public void testFusedEmptyInnerBuildDetection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // l has more rows than r so BuildChoice's primary orientation builds r and alternate builds l.
            execute("INSERT INTO l SELECT (x % 5)::INT, x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(20)");
            execute("INSERT INTO r SELECT (x % 5)::INT, x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(5)");

            // Non-keyed INNER JOIN with empty build via BuildChoice (alternate orientation builds empty l).
            assertFusedProbeSkipped(
                    "SELECT count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE l.ts IN '2099-01-01'",
                    true, true, 1, BuildChoiceExpectation.ALTERNATE
            );
            // Non-keyed INNER JOIN with empty build via BuildChoice (primary orientation builds empty r).
            assertFusedProbeSkipped(
                    "SELECT count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE r.ts IN '2099-01-01'",
                    true, true, 1, BuildChoiceExpectation.PRIMARY
            );
            // Non-keyed INNER JOIN with empty build via build-side filter (no BuildChoice).
            assertFusedProbeSkipped(
                    "SELECT count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE r.k = -999",
                    true, true, 1, BuildChoiceExpectation.NONE
            );
            // Non-keyed INNER JOIN with non-empty build: the cursor runs the probe.
            assertFusedProbeSkipped(
                    "SELECT count(), count(r.k) FROM l JOIN r ON l.k = r.k",
                    true, false, 1, BuildChoiceExpectation.NONE
            );
            // Non-keyed INNER JOIN with LIMIT 0: the cursor never builds (frozen == null).
            assertFusedProbeSkipped(
                    "SELECT count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE r.k = -999 LIMIT 0",
                    true, false, 0, BuildChoiceExpectation.NONE
            );
            // Non-keyed LEFT JOIN with empty build via ON-clause filter: build produces 0 rows, yet outer join still probes, so isOuter == true -> false.
            assertFusedProbeSkipped(
                    "SELECT count(), count(r.k) FROM l LEFT JOIN r ON l.k = r.k AND r.ts IN '2099-01-01'",
                    true, false, 1, BuildChoiceExpectation.NONE
            );
            // Non-keyed RIGHT JOIN with empty build via ON-clause filter: r is the build side and produces 0 rows, yet outer join still probes.
            assertFusedProbeSkipped(
                    "SELECT count(), count(l.k) FROM r RIGHT JOIN l ON r.k = l.k AND r.ts IN '2099-01-01'",
                    true, false, 1, BuildChoiceExpectation.NONE
            );
            // Keyed INNER JOIN with empty build via BuildChoice (alternate orientation builds empty l).
            assertFusedProbeSkipped(
                    "SELECT l.k, count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE l.ts IN '2099-01-01' GROUP BY l.k",
                    true, true, 0, BuildChoiceExpectation.ALTERNATE
            );
            // Keyed INNER JOIN with empty build via BuildChoice (primary orientation builds empty r).
            assertFusedProbeSkipped(
                    "SELECT l.k, count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE r.ts IN '2099-01-01' GROUP BY l.k",
                    true, true, 0, BuildChoiceExpectation.PRIMARY
            );
            // Keyed INNER JOIN with empty build via build-side filter (no BuildChoice).
            assertFusedProbeSkipped(
                    "SELECT l.k, count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE r.k = -999 GROUP BY l.k",
                    true, true, 0, BuildChoiceExpectation.NONE
            );
            // Keyed INNER JOIN with non-empty build: the cursor runs the probe and returns 5 groups.
            assertFusedProbeSkipped(
                    "SELECT l.k, count(), count(r.k) FROM l JOIN r ON l.k = r.k GROUP BY l.k",
                    true, false, 5, BuildChoiceExpectation.NONE
            );
            // Keyed INNER JOIN with LIMIT 0: the cursor never builds (frozen == null).
            assertFusedProbeSkipped(
                    "SELECT l.k, count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE r.k = -999 GROUP BY l.k LIMIT 0",
                    true, false, 0, BuildChoiceExpectation.NONE
            );
            // Keyed LEFT JOIN with empty build via ON-clause filter: outer join still probes and returns 5 groups.
            assertFusedProbeSkipped(
                    "SELECT l.k, count(), count(r.k) FROM l LEFT JOIN r ON l.k = r.k AND r.ts IN '2099-01-01' GROUP BY l.k",
                    true, false, 5, BuildChoiceExpectation.NONE
            );
            // Non-fused plan (plain scan).
            assertFusedProbeSkipped(
                    "SELECT count() FROM l",
                    false, false, 1, BuildChoiceExpectation.NONE
            );
            // Non-fused join (fused flag disabled).
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            try {
                assertFusedProbeSkipped(
                        "SELECT count(), count(r.k) FROM l JOIN r ON l.k = r.k WHERE l.ts IN '2099-01-01'",
                        false, false, 1, BuildChoiceExpectation.NONE
                );
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
            }
        });
    }

    @Test
    public void testFusedEmptyInnerBuildReconcileGuards() {
        final QueryRunner runner = new QueryRunner(
                engine, sqlExecutionContext,
                false, false, false, false, null, true, new ObjList<>(), null
        );
        final String sql = "SELECT count() FROM l JOIN r ON l.k = r.k";
        final RowSetDigest rows = new RowSetDigest();
        rows.of(new boolean[]{false});
        rows.addCell("0");
        rows.endRow();
        final RowSetDigest empty = new RowSetDigest();

        final QueryRunner.Outcome succeedingEmptyInner = QueryRunner.Outcome.ok(1, false, -1, false, false, true, true, false, false, new boolean[0]);
        final QueryRunner.Outcome succeedingKeyedEmptyInner = QueryRunner.Outcome.ok(0, false, -1, false, false, true, true, false, false, new boolean[0]);
        final QueryRunner.Outcome succeedingNormalFused = QueryRunner.Outcome.ok(1, false, -1, false, false, true, false, false, false, new boolean[0]);
        final ImplicitCastException castError = ImplicitCastException.inconvertibleValue(
                "101", ColumnType.LONG, ColumnType.DECIMAL
        );
        final QueryRunner.Outcome nonFusedCastError = QueryRunner.Outcome.error(
                castError, "inconvertible", false, false, false
        );
        final QueryRunner.Outcome fusedCastError = QueryRunner.Outcome.error(
                castError, "inconvertible", false, true, false
        );
        final QueryRunner.Outcome nonFusedRuntimeError = QueryRunner.Outcome.error(
                new RuntimeException("boom"), "boom", false, false, false
        );

        // Non-fused ImplicitCastException vs succeeding empty-INNER fused plan is skipped in either order.
        QueryRunner.Result r1 = runner.reconcilePair(
                sql, nonFusedCastError, succeedingEmptyInner, empty, rows, true, "fused diff", "ordinary", "fused"
        );
        assertFalse(r1.isFailed());
        assertTrue(r1.isSkipped());
        assertEquals("fused-empty-inner-build ImplicitCastException", r1.getSkipReason());

        QueryRunner.Result r2 = runner.reconcilePair(
                sql, succeedingEmptyInner, nonFusedCastError, rows, empty, true, "fused diff", "fused", "ordinary"
        );
        assertFalse(r2.isFailed());
        assertTrue(r2.isSkipped());
        assertEquals("fused-empty-inner-build ImplicitCastException", r2.getSkipReason());

        // Keyed empty-INNER fused plan (rowsRead == 0) must still take the fused-empty-inner-build
        // guard rather than falling through to unsatisfiable-shortcircuit.
        final String keyedSql = "SELECT l.k, count() FROM l JOIN r ON l.k = r.k GROUP BY l.k";
        QueryRunner.Result r1Keyed = runner.reconcilePair(
                keyedSql, nonFusedCastError, succeedingKeyedEmptyInner, empty, empty, true, "fused diff", "ordinary", "fused"
        );
        assertFalse(r1Keyed.isFailed());
        assertTrue(r1Keyed.isSkipped());
        assertEquals("fused-empty-inner-build ImplicitCastException", r1Keyed.getSkipReason());

        QueryRunner.Result r2Keyed = runner.reconcilePair(
                keyedSql, succeedingKeyedEmptyInner, nonFusedCastError, empty, empty, true, "fused diff", "fused", "ordinary"
        );
        assertFalse(r2Keyed.isFailed());
        assertTrue(r2Keyed.isSkipped());
        assertEquals("fused-empty-inner-build ImplicitCastException", r2Keyed.getSkipReason());

        // Two fused runs (erroring side also fused) must NOT be skipped.
        QueryRunner.Result r3 = runner.reconcilePair(
                sql, fusedCastError, succeedingEmptyInner, empty, rows, true, "JIT diff", "jit-off", "jit-on"
        );
        assertTrue(r3.isFailed());
        assertFalse(r3.isSkipped());

        QueryRunner.Result r4 = runner.reconcilePair(
                sql, succeedingEmptyInner, fusedCastError, rows, empty, true, "JIT diff", "jit-on", "jit-off"
        );
        assertTrue(r4.isFailed());
        assertFalse(r4.isSkipped());

        // Non-ImplicitCastException error must NOT be skipped.
        QueryRunner.Result r5 = runner.reconcilePair(
                sql, nonFusedRuntimeError, succeedingEmptyInner, empty, rows, true, "fused diff", "ordinary", "fused"
        );
        assertTrue(r5.isFailed());
        assertFalse(r5.isSkipped());

        // Succeeding fused plan that did not skip probing must NOT be skipped.
        QueryRunner.Result r6 = runner.reconcilePair(
                sql, nonFusedCastError, succeedingNormalFused, empty, rows, true, "fused diff", "ordinary", "fused"
        );
        assertTrue(r6.isFailed());
        assertFalse(r6.isSkipped());
    }

    @Test
    public void testLimitOverStreamGroupByDetection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT x, timestamp_sequence(0, 1000000L) FROM long_sequence(10)");

            assertLimitOverStream("SELECT ts, sum(l) s FROM t SAMPLE BY 1s LIMIT 3", true);
            assertLimitOverStream("SELECT * FROM (SELECT ts, sum(l) s FROM t SAMPLE BY 1s) WHERE s > 0 LIMIT 3", true);
            assertLimitOverStream("SELECT ts, s + 1 FROM (SELECT ts, sum(l) s FROM t SAMPLE BY 1s) LIMIT 3", true);
            assertLimitOverStream("SELECT DISTINCT (x * x)::DECIMAL(9, 6), x FROM long_sequence(39) LIMIT 16", true);
            assertLimitOverStream("SELECT ts, sum(l) s FROM t SAMPLE BY 1s", false);
            assertLimitOverStream("SELECT ts, sum(l) s FROM t SAMPLE BY 1s LIMIT -3", false);
            assertLimitOverStream("SELECT ts, sum(l::DOUBLE) s FROM t SAMPLE BY 1s ORDER BY s LIMIT 3", false);
        });
    }

    private static void assertBlockingAggregation(String sql, boolean expected) throws Exception {
        // engine.select wraps the plan in a QueryProgress factory, so the aggregation
        // is reached through getBaseFactory; the oracle walks that chain.
        // the predicates walk the factories of the legacy engine, which the fuzzer asks them about
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
            assertEquals(
                    "blocking-aggregation detection for: " + sql,
                    expected,
                    QueryRunner.factoryHasBlockingAggregation(factory)
            );
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static void assertEarlyExit(String sql, boolean expected) throws Exception {
        // engine.select wraps the plan in a QueryProgress factory, so the early-exit
        // group by is reached through getBaseFactory; the oracle walks that chain.
        // the predicates walk the factories of the legacy engine, which the fuzzer asks them about
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
            assertEquals(
                    "early-exit detection for: " + sql,
                    expected,
                    QueryRunner.factoryHasEarlyExitGroupBy(factory)
            );
            // Spot-check the factory predicate the walk relies on against the
            // first GroupByNotKeyedRecordCursorFactory on the base chain.
            for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
                if (f instanceof GroupByNotKeyedRecordCursorFactory groupBy) {
                    assertEquals(sql, expected, groupBy.isEarlyExitSupported());
                    break;
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static HashJoinGroupByBuildChoiceRecordCursorFactory findBuildChoice(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof HashJoinGroupByBuildChoiceRecordCursorFactory choice) {
                return choice;
            }
        }
        return null;
    }

    private void assertFusedProbeSkipped(
            String sql,
            boolean expectedFused,
            boolean expectedProbeSkipped,
            int expectedRows,
            BuildChoiceExpectation expectedBuildChoice
    ) throws Exception {
        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // Fused hash-join build-choice and probe-skip counters belong to LEGACY cursor factories.
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int rowCount = 0;
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    assertEquals("row count for: " + sql, expectedRows, rowCount);
                }
                return;
            }
            assertEquals("fused detection for: " + sql, expectedFused, QueryRunner.factoryHasFusedHashJoin(factory));
            final HashJoinGroupByBuildChoiceRecordCursorFactory buildChoice = findBuildChoice(factory);
            if (expectedBuildChoice == BuildChoiceExpectation.NONE) {
                assertNull("unexpected BuildChoice for: " + sql, buildChoice);
            } else {
                assertNotNull("expected BuildChoice for: " + sql, buildChoice);
            }
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                if (buildChoice != null) {
                    assertEquals(
                            "BuildChoice alternate selection for: " + sql,
                            expectedBuildChoice == BuildChoiceExpectation.ALTERNATE,
                            buildChoice.isAlternateChosen()
                    );
                }
                // Before the first row is pulled, buildResult() has not run (frozen == null).
                assertEquals("pre-build probe-skipped for: " + sql, false, QueryRunner.factorySkippedFusedProbe(factory));
                int rowCount = 0;
                while (cursor.hasNext()) {
                    rowCount++;
                }
                assertEquals("row count for: " + sql, expectedRows, rowCount);
                assertEquals("probe-skipped detection for: " + sql, expectedProbeSkipped, QueryRunner.factorySkippedFusedProbe(factory));
            }
            // After cursor.close(), atom.clear() clears frozen so isProbeSkipped() is false again.
            assertEquals("post-close probe-skipped for: " + sql, false, QueryRunner.factorySkippedFusedProbe(factory));
        }
    }

    private void assertLimitOverStream(String sql, boolean expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .withBatchPlanContaining("Stream Group By")
                .assertsPlanContaining("Stream Group By");
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // QueryRunner.factoryHasLimitOverStream inspects LEGACY RecordCursorFactory chains.
            return;
        }
        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
            assertEquals("limit-over-stream detection for: " + sql, expected, QueryRunner.factoryHasLimitOverStream(factory));
        }
    }

    private enum BuildChoiceExpectation {
        NONE,
        PRIMARY,
        ALTERNATE
    }
}
