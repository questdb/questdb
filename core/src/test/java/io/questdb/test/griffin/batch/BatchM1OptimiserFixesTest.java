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

package io.questdb.test.griffin.batch;

import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.StaleViewCheckFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.Condition;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.RuntimeFilterPlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Targeted regression tests for Module M1 (SQL hints, binding, and logical optimiser) deep audit fixes:
 * NullRowEvaluator short-circuiting, RuntimeFilterPlanning SMALLER cycle detection and diamond CTE traversal,
 * BuildRowNumbers functional dependency checks, PlanMatcher read_mode and observed-call handling,
 * set-operation computed ORDER BY hint propagation, CorrelationKeyProjection conjunct order and lifting guards,
 * SubplanSharing observed remainder guard, WindowCallReduction metadata/observed preservation,
 * WindowMatch chained intra-projection references, SqlHintParser quote validation, and PlanHints/PartialAggregation/TimeOrder.
 */
public class BatchM1OptimiserFixesTest extends AbstractCairoTest {

    @Test
    public void testBuildRowNumbersRejectsIntraProjectionAliasAndSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f (did INT, v LONG)");
            execute("INSERT INTO f VALUES (20, 100), (30, 200), (40, 300), (12, 50), (13, 70)");
            execute("CREATE TABLE d (id INT, g INT)");
            // Two rows share g = 1 with different ids so their derived join keys differ.
            execute("INSERT INTO d VALUES (1, 1), (2, 1), (3, 2)");
            execute("CREATE TABLE s (x INT)");
            execute("INSERT INTO s VALUES (10), (11)");

            // M1-H4 (a): intra-projection alias tmp -> tmp * 10 must not be treated as computed from g alone.
            final String aliasSql = """
                    SELECT d.g, sum(f.v) s
                    FROM f
                    JOIN (SELECT id, g, id + g AS tmp, tmp * 10 AS k FROM d) d ON f.did = d.k
                    GROUP BY d.g
                    ORDER BY d.g""";
            assertBatch(aliasSql, "g\ts\n1\t300\n");
            Assert.assertFalse(
                    "BuildRowNumbers must not group by build row for intra-projection alias join key",
                    explain(QueryEngine.BATCH, aliasSql).contains("groups: by build row")
            );

            // M1-H4 (b): scalar subquery join key must not be treated as computed from g alone.
            final String subqueryCmpSql = """
                    SELECT d.g, sum(f.v) s
                    FROM f
                    JOIN (SELECT id, g, (g = (SELECT max(x) FROM s))::INT + 20 AS k FROM d) d ON f.did = d.k
                    GROUP BY d.g
                    ORDER BY d.g""";
            assertBatch(subqueryCmpSql, "g\ts\n1\t200\n2\t100\n");
            Assert.assertFalse(
                    "BuildRowNumbers must not group by build row for scalar subquery join key",
                    explain(QueryEngine.BATCH, subqueryCmpSql).contains("groups: by build row")
            );

            final String subqueryDecimalSql = """
                    SELECT d.g, sum(f.v) s
                    FROM f
                    JOIN (SELECT id, g, ((SELECT max(x)::DECIMAL(10, 0) FROM s) + id::DECIMAL(10, 0))::INT AS k FROM d) d ON f.did = d.k
                    GROUP BY d.g
                    ORDER BY d.g""";
            assertBatch(subqueryDecimalSql, "g\ts\n1\t120\n");
            Assert.assertFalse(
                    "BuildRowNumbers must not group by build row for decimal scalar subquery join key",
                    explain(QueryEngine.BATCH, subqueryDecimalSql).contains("groups: by build row")
            );
        });
    }

    @Test
    public void testCorrelationKeyProjectionPreservesShortCircuitAndGuardsLifting() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT)");
            execute("INSERT INTO a VALUES (1, 1), (2, 2), (3, 5)");
            execute("CREATE TABLE b (id INT, k INT, y INT, bad STRING)");
            // Row id 12 matches b.y = a.x + 1 (y = 2) for a.id = 1, but fails b.k = a.x + 1 (k = 99) and holds unparseable text in `bad`.
            execute("INSERT INTO b VALUES (10, 2, 2, '1.50'), (11, 3, 3, '2.50'), (12, 99, 2, 'not_a_decimal')");
            execute("CREATE TABLE c (k INT, y INT, bad STRING)");
            // Row k = 99 joins with b.id = 12 (b.y = 2, c.y = 7 -> b.y + c.y = 9 != 2) and holds unparseable text in `bad`.
            execute("INSERT INTO c VALUES (2, 0, '1.00'), (3, 0, '2.00'), (99, 7, 'still_bad')");
            execute("CREATE TABLE d (k INT, bad STRING)");
            execute("INSERT INTO d VALUES (2, '1.00'), (3, '2.00'), (99, 'boom')");

            final String expectedIds = "id\n1\n2\n";

            // M1-M2 (a): short-circuit AND order in correlated filter must not move rewritten equality after fallible predicate.
            // b.y = a.x + 1 keys the semi join; b.k = a.x + 1 is rewritten in place by CorrelationKeyProjection and stays in
            // the correlated filter ahead of the fallible correlated decimal cast, guarding row id 12 (y = 2, k = 99).
            final String shortCircuitFilter = """
                    SELECT a.id
                    FROM a
                    WHERE EXISTS (
                        SELECT 1 FROM b
                        WHERE b.y = a.x + 1 AND b.k = a.x + 1 AND b.bad::DECIMAL(4, 2) > a.id::DECIMAL(4, 2) - 10m
                    )
                    ORDER BY a.id""";
            TestUtils.assertEquals(expectedIds, rows(QueryEngine.BATCH, shortCircuitFilter));

            // Also verify correlated scalar subquery on both LEGACY and BATCH.
            final String scalarShortCircuit = """
                    SELECT a.id
                    FROM a
                    WHERE (SELECT count() FROM b WHERE b.y = a.x + 1 AND b.k = a.x + 1 AND b.bad::DECIMAL(4, 2) > a.id::DECIMAL(4, 2) - 10m) > 0
                    ORDER BY a.id""";
            TestUtils.assertEquals(expectedIds, rows(QueryEngine.LEGACY, scalarShortCircuit));
            TestUtils.assertEquals(expectedIds, rows(QueryEngine.BATCH, scalarShortCircuit));

            // M1-M2 (b): observed predicate after rewritten correlated equality must stay after equality.
            final AtomicInteger obsCalls = new AtomicInteger();
            registerObservedIntFunc("m1_corr_obs", obsCalls);
            try {
                final String obsFilter = """
                        SELECT a.id
                        FROM a
                        WHERE EXISTS (
                            SELECT 1 FROM b
                            WHERE b.y = a.x + 1 AND b.k = a.x + 1 AND m1_corr_obs(b.id) > a.id - 10
                        )
                        ORDER BY a.id""";
                obsCalls.set(0);
                final String batch = rows(QueryEngine.BATCH, obsFilter);
                TestUtils.assertEquals(expectedIds, batch);
                // Only rows passing both b.y = a.x + 1 and b.k = a.x + 1 (ids 10 and 11) invoke m1_corr_obs; id 12 (y = 2, k = 99) must not.
                Assert.assertEquals("observed call must run only after rewritten equality filters out id 12", 2, obsCalls.get());
            } finally {
                unregisterFunc("m1_corr_obs");
            }

            // M1-M2 (c): joinedEqualities must not be lifted past a fallible trailing conjunct or fallible later join step.
            final String liftTrailingFallible = """
                    SELECT a.id
                    FROM a
                    WHERE EXISTS (
                        SELECT 1 FROM b JOIN c ON b.k = c.k
                        WHERE b.y = a.x + 1 AND b.y + c.y = a.x + 1 AND c.bad::DECIMAL(4, 2) > a.id::DECIMAL(4, 2) - 10m
                    )
                    ORDER BY a.id""";
            TestUtils.assertEquals(expectedIds, rows(QueryEngine.BATCH, liftTrailingFallible));

            final String liftLaterStepFallible = """
                    SELECT a.id
                    FROM a
                    WHERE EXISTS (
                        SELECT 1
                        FROM (SELECT b.k, b.y, b.y + c.y AS s FROM b JOIN c ON b.k = c.k) bc
                        JOIN d ON bc.k = d.k AND d.bad::DECIMAL(4, 2) > a.id::DECIMAL(4, 2) - 10m
                        WHERE bc.y = a.x + 1 AND bc.s = a.x + 1
                    )
                    ORDER BY a.id""";
            TestUtils.assertEquals(expectedIds, rows(QueryEngine.BATCH, liftLaterStepFallible));
        });
    }

    @Test
    public void testLowFixesParallelDeclaredUpdateHintAndPartialAggFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a VALUES (1, 1, 10, '2025-01-01T00:00:00.000000Z'), (2, 1, -5, '2025-01-01T00:01:00.000000Z'), (3, 2, 20, '2025-01-01T00:02:00.000000Z')");
            execute("CREATE TABLE b (k INT, w INT)");
            execute("INSERT INTO b VALUES (1, 100), (2, 200)");

            // M1-L5: PlanHints.isDeclared(SqlHints.PARALLEL_HINT) returns true when outermost parallel hint is present.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory ignored = compiler.compile("SELECT /*+ parallel(2) */ id FROM a", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(compiler.getPlanHintsForTesting().isDeclared(SqlHints.PARALLEL_HINT));
                    Assert.assertEquals(2, compiler.getPlanHintsForTesting().getWorkerLimit());
                }
                try (RecordCursorFactory ignored = compiler.compile("SELECT id FROM a", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertFalse(compiler.getPlanHintsForTesting().isDeclared(SqlHints.PARALLEL_HINT));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            // M1-L4: UPDATE and EXPLAIN UPDATE work cleanly under both engines without unreachable UPDATE hint branch.
            for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                sqlExecutionContext.setQueryEngine(qe);
                try {
                    Assert.assertFalse(rows(qe, "EXPLAIN UPDATE a SET v = v + 1 WHERE id = 1").isEmpty());
                    execute("UPDATE a SET v = v + 1 WHERE id = 1");
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }
            }
            assertBatch("SELECT id, v FROM a ORDER BY id", """
                    id\tv
                    1\t12
                    2\t-5
                    3\t20
                    """);

            // M1-L6: TimeOrder sorts both UNION ALL and UNION before SAMPLE BY (a row 1 was incremented twice: 10 -> 12).
            final String unionAllSampleBy = """
                    SELECT ts, sum(v) s
                    FROM (
                        (SELECT ts, v FROM a UNION ALL SELECT ts, v FROM a) TIMESTAMP(ts)
                    )
                    SAMPLE BY 1m""";
            TestUtils.assertEquals("""
                    ts\ts
                    2025-01-01T00:00:00.000000Z\t24
                    2025-01-01T00:01:00.000000Z\t-10
                    2025-01-01T00:02:00.000000Z\t40
                    """, rows(QueryEngine.BATCH, unionAllSampleBy));
            TestUtils.assertContains(explain(QueryEngine.BATCH, unionAllSampleBy), "Sort");

            final String unionSampleBy = """
                    SELECT ts, sum(v) s
                    FROM (
                        (SELECT ts, v FROM a UNION SELECT ts, v FROM a) TIMESTAMP(ts)
                    )
                    SAMPLE BY 1m""";
            TestUtils.assertEquals("""
                    ts\ts
                    2025-01-01T00:00:00.000000Z\t12
                    2025-01-01T00:01:00.000000Z\t-5
                    2025-01-01T00:02:00.000000Z\t20
                    """, rows(QueryEngine.BATCH, unionSampleBy));
            TestUtils.assertContains(explain(QueryEngine.BATCH, unionSampleBy), "Sort");

            // M1-L7: PartialAggregation filtered aggregate descriptor cache works across repeated compiles.
            final String partialSql = """
                    SELECT /*+ place_group_by(a) */ a.k, sum(a.v) FILTER (WHERE a.v > 0) s, count(*) FILTER (WHERE a.v > 1) c
                    FROM a JOIN b ON a.k = b.k
                    GROUP BY a.k
                    ORDER BY a.k""";
            final String expectedPartial = """
                    k\ts\tc
                    1\t12\t1
                    2\t20\t1
                    """;
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int i = 0; i < 3; i++) {
                    try (RecordCursorFactory factory = compiler.compile(partialSql, sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertEquals(expectedPartial, rowsOf(factory));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testObservedUncorrelatedSubqueryNotDuplicatedByUnionPushdownOrConjunctSubstitution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT)");
            execute("CREATE TABLE t2 (id INT)");
            execute("CREATE TABLE s (v INT)");
            execute("INSERT INTO t1 VALUES (1), (2), (3)");
            execute("INSERT INTO t2 VALUES (2), (3), (4)");
            execute("INSERT INTO s VALUES (1), (2)");

            final AtomicInteger calls = new AtomicInteger();
            final String fn = "test_b1_obs_cnt";
            registerObservedIntFunc(fn, calls);
            try {
                // 1. UNION ALL filter pushdown must NOT duplicate a conjunct holding an observed uncorrelated
                //    scalar subquery into both branches (s has 2 rows -> fn runs exactly 2 times, not 4).
                final String unionSql = "SELECT id FROM (SELECT id FROM t1 UNION ALL SELECT id FROM t2) "
                        + "WHERE id > (SELECT max(" + fn + "(v)) FROM s) ORDER BY id";
                calls.set(0);
                assertBatch(unionSql, "id\n3\n3\n4\n");
                Assert.assertEquals("UNION ALL filter pushdown must not duplicate observed scalar subquery", 2, calls.get());

                // 2. Project ConjunctSubstitution must NOT duplicate an observed uncorrelated scalar subquery
                //    into the enclosing WHERE filter (t1 has id=1,2,3 and max(s.v)=2 -> id=3 survives -> a=3, b=4).
                final String projectSql = "SELECT a, a + 1 AS b "
                        + "FROM (SELECT CASE WHEN id > (SELECT max(" + fn + "(v)) FROM s) THEN id ELSE 0 END AS a FROM t1) "
                        + "WHERE a > 0 ORDER BY a";
                calls.set(0);
                assertBatch(projectSql, "a\tb\n3\t4\n");
                Assert.assertEquals("ConjunctSubstitution must not duplicate observed scalar subquery", 2, calls.get());
            } finally {
                unregisterFunc(fn);
            }
        });
    }

    @Test
    public void testBatchLiveViewStandaloneCursorResetsMemoryTracker() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lv_base (ts TIMESTAMP, k INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO lv_base VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 10.0),
                        ('2024-01-01T00:01:00.000000Z', 1, 20.0),
                        ('2024-01-01T00:02:00.000000Z', 2, 5.0)
                    """);
            drainWalQueue();

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final LiveViewCompileMode prevMode = sqlExecutionContext.getLiveViewCompileMode();
            final MemoryTracker prevTracker = sqlExecutionContext.getMemoryTracker();
            final String lvSql = "SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM lv_base";
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 RecordCursorFactory compiled = compiler.compile(lvSql, sqlExecutionContext).getRecordCursorFactory()) {
                sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.NONE);
                RecordCursorFactory factory = compiled;
                while (!(factory instanceof BatchLiveViewWindowFactory) && factory.getBaseFactory() != null) {
                    factory = factory.getBaseFactory();
                }
                Assert.assertTrue("expected BatchLiveViewWindowFactory under " + compiled.getClass().getSimpleName(),
                        factory instanceof BatchLiveViewWindowFactory);

                // 1. Normal open/drain/close releases all MemoryTracker charges.
                try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 101, MemoryTrackerWorkload.QUERY)) {
                    sqlExecutionContext.setMemoryTracker(tracker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(3, rows);
                    }
                    Assert.assertEquals("normal close must release tracker bytes", 0L, tracker.getUsed());

                    // 2. Double close is idempotent and leaves tracker at 0.
                    final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                    try {
                        Assert.assertTrue(cursor.hasNext());
                    } finally {
                        cursor.close();
                        cursor.close();
                    }
                    Assert.assertEquals("double close must leave tracker at 0", 0L, tracker.getUsed());
                }

                // 3. Partial-open OOM failure releases all tracker charges and leaves factory reusable.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128);
                try (MemoryTracker tightTracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 102, MemoryTrackerWorkload.QUERY)) {
                    sqlExecutionContext.setMemoryTracker(tightTracker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // drain until memory limit triggers
                        }
                        Assert.fail("expected OOM under tight memory limit");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                    }
                    Assert.assertEquals("partial-open OOM must release tracker bytes", 0L, tightTracker.getUsed());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // 4. Factory remains healthy after partial-open OOM.
                try (MemoryTracker healthyTracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 103, MemoryTrackerWorkload.QUERY)) {
                    sqlExecutionContext.setMemoryTracker(healthyTracker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(3, rows);
                    }
                    Assert.assertEquals(0L, healthyTracker.getUsed());
                }
            } finally {
                sqlExecutionContext.setMemoryTracker(prevTracker);
                sqlExecutionContext.setLiveViewCompileMode(prevMode);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testNullRowEvaluatorShortCircuitPreservesTypesSubqueriesAdminAndObserved() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (id INT, b BOOLEAN)");
                execute("INSERT INTO t VALUES (1, true), (2, false)");
                execute("CREATE TABLE secret (v INT)");
                execute("INSERT INTO secret VALUES (42)");

                // M1-H1 (a): NULL constant in AND/OR short-circuit emits typed BOOLEAN (never ColumnType.NULL).
                assertBatch("""
                        SELECT id, a
                        FROM (SELECT id, NULL a FROM t UNION ALL SELECT id, b a FROM t)
                        WHERE (a AND id > 0) OR id = 2
                        ORDER BY id, a""", """
                        id\ta
                        1\ttrue
                        2\tfalse
                        2\tfalse
                        """);
                assertBatch("""
                        SELECT id, a
                        FROM (SELECT id, NULL a FROM t UNION ALL SELECT id, b a FROM t)
                        WHERE NOT (a AND id = 1)
                        ORDER BY id, a""", """
                        id\ta
                        1\tfalse
                        2\tfalse
                        2\tfalse
                        """);
                assertBatch("""
                        SELECT id, a
                        FROM (SELECT id, NULL a FROM t UNION ALL SELECT id, b a FROM t)
                        WHERE (false OR a) OR id = 2
                        ORDER BY id, a""", """
                        id\ta
                        1\ttrue
                        2\tfalse
                        2\tfalse
                        """);
                assertBatch("""
                        SELECT t.id, r.b
                        FROM t LEFT JOIN t r ON t.id = r.id AND r.id = 99
                        WHERE (r.b AND true) OR (false OR NULL) OR t.id = 1
                        ORDER BY t.id""", """
                        id\tb
                        1\tfalse
                        """);

                // R2-H1: non-constant ColumnType.NULL expression/column in AND(TRUE, flag) / OR(FALSE, flag) must NOT
                // be returned directly as a non-BOOLEAN predicate (which trips PlanVerifier.PREDICATE_TYPE under
                // paranoia) and must fold to a typed BOOLEAN false constant rather than leaking an un-folded
                // ColumnType.NULL argument into AND/OR.
                // The inner LIMIT 10 keeps `flag` as a ColumnExpression(ColumnType.NULL) while the outer projection
                // substitutes `a -> 1` into NullRowEvaluator.foldConstants().
                assertBatch("""
                        SELECT id, flag
                        FROM (SELECT 1 a, flag, id FROM (SELECT NULL flag, id FROM t LIMIT 10))
                        WHERE a = 99 OR flag
                        ORDER BY id""", "id\tflag\n");
                assertBatch("""
                        SELECT id, flag
                        FROM (SELECT 1 a, flag, id FROM (SELECT NULL flag, id FROM t LIMIT 10))
                        WHERE (a = 1 AND flag) OR false
                        ORDER BY id""", "id\tflag\n");
                assertBatch("""
                        SELECT id, flag
                        FROM (SELECT 1 a, flag, id FROM (SELECT NULL flag, id FROM t LIMIT 10))
                        WHERE NOT (a = 1 AND flag)
                        ORDER BY id""", """
                        id\tflag
                        1\tnull
                        2\tnull
                        """);
                assertBatch("""
                        SELECT id, flag
                        FROM (SELECT 1 a, flag, id FROM (SELECT NULL flag, id FROM t LIMIT 10))
                        WHERE (a = 1 AND flag) OR id = 2
                        ORDER BY id""", """
                        id\tflag
                        2\tnull
                        """);
                assertBatch("""
                        SELECT id, flag
                        FROM (SELECT 1 a, flag, id FROM (SELECT NULL flag, id FROM t LIMIT 10))
                        WHERE a = 1 AND (flag OR false)
                        ORDER BY id""", "id\tflag\n");
                TestUtils.assertEquals("id\tflag\n", rows(QueryEngine.BATCH, """
                        SELECT id, flag
                        FROM (SELECT 1 a, CASE WHEN id > 0 THEN NULL ELSE NULL END flag, id FROM (SELECT id FROM t LIMIT 10))
                        WHERE a = 1 AND flag
                        ORDER BY id"""));
                TestUtils.assertEquals("id\tflag\n", rows(QueryEngine.BATCH, """
                        SELECT id, flag
                        FROM (SELECT 1 a, CASE WHEN id > 0 THEN NULL ELSE NULL END flag, id FROM (SELECT id FROM t LIMIT 10))
                        WHERE a = 99 OR flag
                        ORDER BY id"""));

                // M1-H1 (b): view definition compile preserves CursorExpression / foldedSubqueries across short-circuiting.
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    execute("""
                            CREATE VIEW v_m1_h1_and AS (
                                SELECT id, a
                                FROM (SELECT 1 a, id FROM t UNION ALL SELECT 2 a, id FROM t)
                                WHERE a = 99 AND (SELECT max(v) FROM secret) > 0
                            )""");
                    final ViewDefinition viewAnd = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v_m1_h1_and"));
                    Assert.assertTrue(
                            "short-circuited AND in view definition must keep secret table dependency",
                            viewAnd.getDependencies().contains("secret")
                    );

                    execute("""
                            CREATE VIEW v_m1_h1_or AS (
                                SELECT id, a
                                FROM (SELECT 1 a, id FROM t UNION ALL SELECT 2 a, id FROM t)
                                WHERE a = 1 OR (SELECT max(v) FROM secret) > 0
                            )""");
                    final ViewDefinition viewOr = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v_m1_h1_or"));
                    Assert.assertTrue(
                            "short-circuited OR in view definition must keep secret table dependency",
                            viewOr.getDependencies().contains("secret")
                    );

                    execute("""
                            CREATE VIEW v_m1_r2_h1_null_col AS (
                                SELECT id, flag
                                FROM (SELECT 1 a, flag, id FROM (SELECT NULL flag, id FROM t LIMIT 10))
                                WHERE (a = 99 AND (SELECT max(v) FROM secret) > 0) OR flag
                            )""");
                    final ViewDefinition viewNullCol = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v_m1_r2_h1_null_col"));
                    Assert.assertTrue(
                            "folded AND(TRUE, col::NULL) in view definition must keep secret table dependency",
                            viewNullCol.getDependencies().contains("secret")
                    );
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }

                // M1-H1 (c): administrativeFact preserved when NullRowEvaluator folds short-circuited AND/OR.
                registerAdminBoolFunc("m1_admin_bool");
                try {
                    final String adminPivotSql = """
                            SELECT id
                            FROM (SELECT 1 a, id FROM t UNION ALL SELECT 2 a, id FROM t)
                            WHERE a = 99 AND m1_admin_bool()""";
                    assertViewMetadataSubqueryRejected(adminPivotSql, "m1_admin_bool");
                } finally {
                    unregisterFunc("m1_admin_bool");
                }

                // M1-H1 (d): observed call must not be dropped by short-circuiting AND/OR.
                final AtomicInteger obsCalls = new AtomicInteger();
                registerObservedBoolFunc("m1_null_eval_obs", obsCalls);
                try {
                    final String obsSql = """
                            SELECT id, a
                            FROM (SELECT 1 a, id FROM t UNION ALL SELECT 2 a, id FROM t)
                            WHERE m1_null_eval_obs(id) AND a = 1
                            ORDER BY id""";
                    obsCalls.set(0);
                    assertBatch(obsSql, """
                            id\ta
                            1\t1
                            2\t1
                            """);
                    // Both branches must evaluate m1_null_eval_obs(id) before a = 1 (4 rows total, not 2).
                    Assert.assertEquals(4, obsCalls.get());
                } finally {
                    unregisterFunc("m1_null_eval_obs");
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testFunctionExpressionOfWithFlagsPreservesFoldedSubqueries() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                // R2-M1 (a): FunctionExpression.ofWithFlags preserves foldedSubqueries (and handles empty case cleanly).
                final FunctionFactoryDescriptor descriptor = engine.getFunctionFactoryCache().getFactories().get("+").getQuick(0);
                final FunctionExpression original = new FunctionExpression().of(
                        descriptor,
                        new ObjList<>(),
                        new IntList(),
                        ColumnType.INT,
                        BoundExpression.DESIGNATED_TIMESTAMP | BoundExpression.ORDERED_INPUT,
                        12
                );
                final FunctionExpression emptyCopy = new FunctionExpression().ofWithFlags(original, BoundExpression.CONSTANT);
                Assert.assertFalse(emptyCopy.hasFoldedSubqueries());
                Assert.assertEquals(BoundExpression.CONSTANT, emptyCopy.getFunctionFlags());

                final Subquery sub1 = new Subquery();
                final Subquery sub2 = new Subquery();
                original.addFoldedSubquery(sub1);
                original.addFoldedSubquery(sub2);
                final FunctionExpression copy = new FunctionExpression().ofWithFlags(original, BoundExpression.STABLE_WITHIN_EXECUTION);
                Assert.assertEquals(BoundExpression.STABLE_WITHIN_EXECUTION, copy.getFunctionFlags());
                Assert.assertTrue(copy.hasFoldedSubqueries());
                Assert.assertNotNull(copy.getFoldedSubqueries());
                Assert.assertEquals(2, copy.getFoldedSubqueries().size());
                Assert.assertSame(sub1, copy.getFoldedSubqueries().getQuick(0));
                Assert.assertSame(sub2, copy.getFoldedSubqueries().getQuick(1));

                // R2-M1 (b): WindowCallReduction current-row rewrite (calling ofWithFlags) preserves folded subqueries
                // in view definitions while rewriting ORDER BY ts ROWS BETWEEN CURRENT ROW AND CURRENT ROW.
                execute("CREATE TABLE t (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                        (1, 10, '2025-01-01T00:00:00.000000Z'),
                        (2, 20, '2025-01-01T00:01:00.000000Z'),
                        (3, 30, '2025-01-01T00:02:00.000000Z')""");
                execute("CREATE TABLE secret (v INT)");
                execute("INSERT INTO secret VALUES (42)");

                final String curWinSelect = """
                        SELECT id,
                               sum(CASE WHEN false AND (x = (SELECT max(v) FROM secret)) THEN 0 ELSE x END)
                                   OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND CURRENT ROW) s
                        FROM t""";
                assertBatch(curWinSelect + " ORDER BY id", """
                        id\ts
                        1\t10.0
                        2\t20.0
                        3\t30.0
                        """);

                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    execute("CREATE VIEW v_m1_r2_cur_win AS (" + curWinSelect + ")");
                    final ViewDefinition viewCurWin = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v_m1_r2_cur_win"));
                    Assert.assertTrue(
                            "current-row window rewrite must preserve secret table dependency in view",
                            viewCurWin.getDependencies().contains("secret")
                    );
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testObservedHostFunctionInsideNestedSubquery() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (id INT, v INT)");
                execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
                execute("CREATE TABLE d (id INT, v INT)");
                execute("INSERT INTO d VALUES (1, 5), (2, 15), (3, 25)");
                execute("CREATE TABLE e (w INT)");
                execute("INSERT INTO e VALUES (1), (2)");

                final AtomicInteger boolCalls = new AtomicInteger();
                final AtomicInteger intCalls = new AtomicInteger();
                registerObservedBoolFunc("m1_r2_obs_bool", boolCalls);
                registerObservedIntFunc("m1_r2_obs_int", intCalls);
                try {
                    // R2-H2 (a): NullRowEvaluator must detect observed host call inside a nested CursorExpression
                    // and refuse to drop it when short-circuiting AND.
                    final String nullEvalSql = """
                            SELECT id, a
                            FROM (SELECT 1 a, id FROM t UNION ALL SELECT 2 a, id FROM t)
                            WHERE (SELECT max(v) FROM d WHERE m1_r2_obs_bool(v)) > 0 AND a = 99
                            ORDER BY id""";
                    boolCalls.set(0);
                    assertBatch(nullEvalSql, "id\ta\n");
                    Assert.assertTrue(
                            "NullRowEvaluator must not drop observed host call inside nested subquery, calls=" + boolCalls.get(),
                            boolCalls.get() > 0
                    );

                    // R2-H2 (b): SubqueryMerge & PlanMatcher must NOT merge equal outer subqueries whose inner
                    // subquery calls an observed host function.
                    final String mergeSql = """
                            SELECT count() FROM t
                            WHERE v < (SELECT max(v) FROM d WHERE v > (SELECT min(w) FROM e WHERE m1_r2_obs_bool(w)))
                               OR v > (SELECT max(v) FROM d WHERE v > (SELECT min(w) FROM e WHERE m1_r2_obs_bool(w)))""";
                    boolCalls.set(0);
                    assertBatch(mergeSql, "count\n4\n");
                    // Both unmerged outer subqueries scan e (2 rows each -> 4 calls total, not 2).
                    Assert.assertEquals("nested observed host call must prevent SubqueryMerge", 4, boolCalls.get());

                    // R2-H2 (c): SubplanSharing & PlanMatcher must NOT share CTE/subplan reads whose filter
                    // contains a nested subquery calling an observed host function.
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try {
                        final String sharingSql = """
                                WITH s AS (
                                    SELECT id, v FROM d WHERE v >= (SELECT min(w) FROM e WHERE m1_r2_obs_bool(w))
                                )
                                SELECT count() FROM s a JOIN s b ON a.id = b.id""";
                        final String sharingPlan = explain(QueryEngine.BATCH, sharingSql);
                        Assert.assertFalse(
                                "SubplanSharing must not share subplan containing nested observed subquery\n" + sharingPlan,
                                sharingPlan.contains("Shared Read")
                        );
                        boolCalls.set(0);
                        assertBatch(sharingSql, "count\n3\n");
                        Assert.assertEquals("unshared CTE reads must execute nested observed subquery twice", 4, boolCalls.get());
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }

                    // R2-H2 (d): WindowCallReduction must NOT fold beyond-frame nth_value when its argument
                    // contains a nested subquery calling an observed host function.
                    final String expectedNth = """
                            id\tnv
                            1\tnull
                            2\tnull
                            3\tnull
                            """;
                    final String nthNestedSql = """
                            SELECT id, nth_value((v = (SELECT max(m1_r2_obs_int(w)) FROM e))::INT, 5)
                                OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) nv
                            FROM d ORDER BY id""";
                    intCalls.set(0);
                    assertBatch(nthNestedSql, expectedNth);
                    Assert.assertTrue("beyond-frame nth_value must not drop nested observed subquery", intCalls.get() > 0);
                    TestUtils.assertContains(explain(QueryEngine.BATCH, nthNestedSql), "Window");

                    // Also test doubly-nested subquery (subquery inside subquery inside beyond-frame nth_value)
                    // to verify re-entrant save/restore of ObservedCallPlanVisitor.isFound.
                    final String doublyNestedNthSql = """
                            SELECT id, nth_value((v = (SELECT max(v) FROM d WHERE v > (SELECT min(m1_r2_obs_int(w)) FROM e)))::INT, 5)
                                OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) nv
                            FROM d ORDER BY id""";
                    intCalls.set(0);
                    assertBatch(doublyNestedNthSql, expectedNth);
                    Assert.assertTrue("beyond-frame nth_value must not drop doubly-nested observed subquery", intCalls.get() > 0);
                    TestUtils.assertContains(explain(QueryEngine.BATCH, doublyNestedNthSql), "Window");
                } finally {
                    unregisterFunc("m1_r2_obs_bool");
                    unregisterFunc("m1_r2_obs_int");
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testPlanMatcherPreservesReadModeHintsAndRejectsObservedMerge() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, v LONG)");
            execute("INSERT INTO t SELECT x::INT, (x % 5)::INT, x * 10 FROM long_sequence(50)");

            final String expectedGroupedSums = """
                    k\tsa\tsb
                    0\t2750\t2750
                    1\t2350\t2350
                    2\t2450\t2450
                    3\t2550\t2550
                    4\t2650\t2650
                    """;
            // M1-H5 (a): SubplanSharing must not merge scans that match different read_mode rules.
            // EXPLAIN prints non-default read modes (read: io) and omits default mmap; two separate scans with one read: io proves no merge occurred.
            final String sharingSql = """
                    SELECT /*+ read_mode((io a) (mmap b)) */ a.k, a.s sa, b.s sb
                    FROM (SELECT k, sum(v) s FROM t a GROUP BY k) a
                    JOIN (SELECT k, sum(v) s FROM t b GROUP BY k) b ON a.k = b.k
                    ORDER BY a.k""";
            assertBatch(sharingSql, expectedGroupedSums);
            final String sharingPlan = explain(QueryEngine.BATCH, sharingSql);
            Assert.assertFalse("read_mode hints must not be spuriously ignored\n" + sharingPlan, sharingPlan.contains(" ignored: "));
            Assert.assertFalse("scans with different read_mode rules must not share\n" + sharingPlan, sharingPlan.contains("Shared Read"));
            Assert.assertEquals("expected two separate Table Scans\n" + sharingPlan, 2, countOccurrences(sharingPlan, "Table Scan"));
            Assert.assertEquals("expected exactly one scan in io mode (other in mmap)\n" + sharingPlan, 1, countOccurrences(sharingPlan, "read: io"));

            // Positive control: a single read_mode(io) rule matching both scans still shares them cleanly.
            final String sharedSameRuleSql = """
                    SELECT /*+ read_mode(io) */ a.k, a.s sa, b.s sb
                    FROM (SELECT k, sum(v) s FROM t a GROUP BY k) a
                    JOIN (SELECT k, sum(v) s FROM t b GROUP BY k) b ON a.k = b.k
                    ORDER BY a.k""";
            assertBatch(sharedSameRuleSql, expectedGroupedSums);
            final String sharedSameRulePlan = explain(QueryEngine.BATCH, sharedSameRuleSql);
            Assert.assertFalse(sharedSameRulePlan, sharedSameRulePlan.contains(" ignored: "));
            TestUtils.assertContains(sharedSameRulePlan, "Shared Read");
            TestUtils.assertContains(sharedSameRulePlan, "read: io");

            // SubqueryMerge must not merge scalar subqueries whose scans match different read_mode rules.
            final String mergeSql = """
                    SELECT /*+ read_mode((io a) (mmap b)) */ count()
                    FROM t c
                    WHERE v <= (SELECT sum(v) FROM t a) AND v >= (SELECT sum(v) FROM t b)""";
            assertBatch(mergeSql, "count\n0\n");
            final String mergePlan = explain(QueryEngine.BATCH, mergeSql);
            Assert.assertFalse("read_mode hints must not be spuriously ignored\n" + mergePlan, mergePlan.contains(" ignored: "));
            Assert.assertEquals("SubqueryMerge must keep both subquery scans separate when read_mode rules differ\n" + mergePlan,
                    3, countOccurrences(mergePlan, "Table Scan"));
            Assert.assertEquals("expected exactly one scan in io mode (other subquery in mmap)\n" + mergePlan,
                    1, countOccurrences(mergePlan, "read: io"));

            // WindowRewrite / WindowMatch must not merge scans with different read_mode rules.
            final StringBuilder expectedWindow = new StringBuilder("id\tm\n");
            for (int id = 1; id <= 50; id++) {
                final int k = id % 5;
                final long maxV = (k == 0 ? 50 : 45 + k) * 10L;
                expectedWindow.append(id).append('\t').append(maxV).append('\n');
            }
            final String windowSql = """
                    SELECT /*+ read_mode((io f) (mmap q_t)) use_window(@q) */ f.id, q.m
                    FROM t f
                    JOIN (SELECT /*+ qb_name(q) */ k, max(v) m FROM t q_t GROUP BY k) q ON q.k = f.k
                    ORDER BY f.id""";
            assertBatch(windowSql, expectedWindow);
            final String windowPlan = explain(QueryEngine.BATCH, windowSql);
            Assert.assertFalse("read_mode rules must not be silently dropped\n" + windowPlan, windowPlan.contains("read_mode("));
            Assert.assertEquals("WindowMatch must keep two scans when read_mode rules differ\n" + windowPlan, 2, countOccurrences(windowPlan, "Table Scan"));
            Assert.assertEquals("expected exactly one scan in io mode\n" + windowPlan, 1, countOccurrences(windowPlan, "read: io"));

            // M1-H5 (b): PlanMatcher must reject merging expressions with observed calls.
            final AtomicInteger obsCalls = new AtomicInteger();
            registerObservedIntFunc("m1_pm_obs", obsCalls);
            try {
                final String obsSubqueryMerge = """
                        SELECT count() FROM t
                        WHERE v <= (SELECT sum(m1_pm_obs(id)) FROM t) AND v >= (SELECT sum(m1_pm_obs(id)) FROM t)""";
                obsCalls.set(0);
                assertBatch(obsSubqueryMerge, "count\n0\n");
                Assert.assertEquals("SubqueryMerge must not merge observed subqueries", 100, obsCalls.get());

                final String obsSubplanSharing = """
                        WITH c AS (SELECT k, sum(m1_pm_obs(id)) s FROM t GROUP BY k)
                        SELECT a.k, a.s sa, b.s sb FROM c a JOIN c b ON a.k = b.k ORDER BY a.k""";
                obsCalls.set(0);
                assertBatch(obsSubplanSharing, """
                        k\tsa\tsb
                        0\t275\t275
                        1\t235\t235
                        2\t245\t245
                        3\t255\t255
                        4\t265\t265
                        """);
                Assert.assertEquals("SubplanSharing must not merge observed CTE copies", 100, obsCalls.get());
            } finally {
                unregisterFunc("m1_pm_obs");
            }
        });
    }

    @Test
    public void testRuntimeFilterBuildSideSmallerCyclePrevention() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fact AS (SELECT x::INT id, (x % 7)::INT k, x * 2 v FROM long_sequence(200))");
            final String savedInputRoot = inputRoot;
            inputRoot = root;
            try {
                writeParquetTable("pq_small1", "SELECT (x % 7)::INT k, x v1 FROM long_sequence(40)", "m1_small1.parquet");
                writeParquetTable("pq_small2", "SELECT (x % 7)::INT k, x v2 FROM long_sequence(20)", "m1_small2.parquet");

                // Single-step BuildSide.SMALLER still plans both IF_SLAVE_BUILT and IF_MASTER_BUILT.
                final StringBuilder expectedSingle = new StringBuilder("id\tv1\n");
                final StringBuilder expectedMulti = new StringBuilder("id\tv1\tv2\n");
                for (int id = 1; id <= 200; id++) {
                    final int k = id % 7;
                    for (int v1 = 1; v1 <= 40; v1++) {
                        if (v1 % 7 == k) {
                            expectedSingle.append(id).append('\t').append(v1).append('\n');
                            for (int v2 = 1; v2 <= 20; v2++) {
                                if (v2 % 7 == k) {
                                    expectedMulti.append(id).append('\t').append(v1).append('\t').append(v2).append('\n');
                                }
                            }
                        }
                    }
                }
                final String singleSql = "SELECT /*+ runtime_filter */ f.id, p1.v1 FROM fact f JOIN read_parquet('m1_small1.parquet') p1 ON f.k = p1.k ORDER BY 1, 2";
                assertBatch(singleSql, expectedSingle);
                inspectRuntimeFilterCatalog(singleSql, catalog -> {
                    Assert.assertEquals(2, catalog.getFilterCount());
                    Assert.assertEquals(Condition.IF_SLAVE_BUILT, catalog.getFilter(0).getCondition());
                    Assert.assertEquals(Condition.IF_MASTER_BUILT, catalog.getFilter(1).getCondition());
                });

                // Multi-step join where both step 1 and step 2 use BuildSide.SMALLER:
                // step 1 pushes to f and p1 (inside step 2's potential MASTER build), so step 2 must NOT push back into f or p1.
                final String multiSql = """
                        SELECT /*+ leading(f p1 p2) runtime_filter */ f.id, p1.v1, p2.v2
                        FROM fact f
                        JOIN read_parquet('m1_small1.parquet') p1 ON f.k = p1.k
                        JOIN read_parquet('m1_small2.parquet') p2 ON f.k = p2.k
                        ORDER BY 1, 2, 3""";
                assertBatch(multiSql, expectedMulti);
                // Also run under parallel(1) to verify serial execution completes cleanly with no deadlock.
                assertBatch(multiSql.replace("runtime_filter", "parallel(1) runtime_filter"), expectedMulti);

                inspectRuntimeFilterCatalog(multiSql, catalog -> {
                    boolean hasStep2PushingIntoStep1Side = false;
                    for (int i = 0, n = catalog.getFilterCount(); i < n; i++) {
                        final RuntimeFilterPlan rf = catalog.getFilter(i);
                        if (rf.getProducerStepPosition() == 2 && rf.getCondition() == Condition.IF_SLAVE_BUILT) {
                            hasStep2PushingIntoStep1Side = true;
                        }
                    }
                    Assert.assertFalse(
                            "step 2 (SMALLER) must not push IF_SLAVE_BUILT back into step 1's sides after step 1 created a wait edge",
                            hasStep2PushingIntoStep1Side
                    );
                });
            } finally {
                inputRoot = savedInputRoot;
            }
        });
    }

    @Test
    public void testRuntimeFilterDiamondCteCompletesInLinearTime() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_t (k INT, v LONG)");
            execute("INSERT INTO base_t VALUES (1, 10), (2, 20), (3, 30)");
            execute("CREATE TABLE dim_t (k INT, name VARCHAR)");
            execute("INSERT INTO dim_t VALUES (1, 'a'), (2, 'b')");

            // (a) 25-level diamond DAG via SourceReadPlan/DomainReadPlan (2^25 = 33,554,432 DAG paths, ~75 parse models):
            // Each nested level correlates against its child through a non-equi scalar subquery, creating a SourceReadPlan
            // diamond at every level. Without visited tracking in RuntimeFilterPlanning.matchesSubtree / isTargetInsideBarrier,
            // compilation hangs for minutes; with visited tracking, compilation finishes in milliseconds.
            String nested25 = "SELECT k FROM base_t";
            for (int i = 1; i <= 25; i++) {
                final String alias = "n" + i;
                nested25 = "SELECT " + alias + ".k FROM (" + nested25 + ") " + alias
                        + " WHERE (SELECT count() FROM dim_t d WHERE d.k > " + alias + ".k) >= 0 LIMIT 100";
            }
            final String diamond25CompileQuery = "SELECT /*+ leading(top dim_t) runtime_filter((dim_t missing_tbl)) */ top.k, dim_t.name"
                    + " FROM (" + nested25 + ") top JOIN dim_t ON top.k = dim_t.k ORDER BY top.k";

            // Smaller 6-level SourceReadPlan diamond executed end-to-end as well.
            String nested6 = "SELECT k FROM base_t";
            for (int i = 1; i <= 6; i++) {
                final String alias = "m" + i;
                nested6 = "SELECT " + alias + ".k FROM (" + nested6 + ") " + alias
                        + " WHERE (SELECT count() FROM dim_t d WHERE d.k > " + alias + ".k) >= 0 LIMIT 100";
            }
            final String diamond6Query = "SELECT /*+ leading(top dim_t) runtime_filter((dim_t missing_tbl)) */ top.k, dim_t.name"
                    + " FROM (" + nested6 + ") top JOIN dim_t ON top.k = dim_t.k ORDER BY top.k";

            // (b) 9-level diamond CTE via SharedReadPlan (2^9 = 512 DAG paths, staying under SqlParser's model budget).
            final StringBuilder cteSql = new StringBuilder();
            cteSql.append("WITH c0 AS (SELECT k, sum(v) v FROM base_t GROUP BY k LIMIT 100)");
            for (int i = 1; i <= 9; i++) {
                cteSql.append(", c").append(i)
                        .append(" AS (SELECT a.k, a.v + b.v v FROM c").append(i - 1)
                        .append(" a JOIN c").append(i - 1)
                        .append(" b ON a.k = b.k)");
            }
            cteSql.append(" SELECT /*+ leading(c9 dim_t) runtime_filter((dim_t missing_tbl)) */ c9.k, dim_t.name")
                    .append(" FROM c9 JOIN dim_t ON c9.k = dim_t.k ORDER BY c9.k");

            final String diamond25RuntimeFilterQuery = "SELECT /*+ leading(top dim_t) runtime_filter */ top.k, dim_t.name"
                    + " FROM (" + nested25 + ") top JOIN dim_t ON top.k = dim_t.k ORDER BY top.k";

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Verify 25-level diamond both compiles AND executes in linear time (SegmentScheduler + SharedInput visited tracking).
                for (String query : new String[]{diamond25CompileQuery, diamond6Query, cteSql.toString()}) {
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertEquals("k\tname\n1\ta\n2\tb\n", rowsOf(factory));
                        final ObjList<String> notes = new ObjList<>();
                        compiler.getPlanHintsForTesting().addNotes(notes);
                        Assert.assertTrue(
                                "expected unmatched target note, got " + notes,
                                notes.indexOf("runtime_filter((dim_t missing_tbl)) ignored: " + PlanHints.RF_UNMATCHED_TARGET) >= 0
                        );
                    }
                }
                // Also execute 25-level diamond with an active runtime filter to exercise hasUnreadyRuntimeFilter in O(V+E).
                try (RecordCursorFactory factory = compiler.compile(diamond25RuntimeFilterQuery, sqlExecutionContext).getRecordCursorFactory()) {
                    TestUtils.assertEquals("k\tname\n1\ta\n2\tb\n", rowsOf(factory));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testSetOperationComputedOrderPreservesOutermostHints() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b LONG)");
            execute("INSERT INTO t1 VALUES (1, 10), (3, 30)");
            execute("CREATE TABLE t2 (a INT, b LONG)");
            execute("INSERT INTO t2 VALUES (2, 20), (3, 30)");

            final String[][] setOps = {
                    {"UNION ALL", "a\n3\n3\n2\n1\n"},
                    {"UNION", "a\n3\n2\n1\n"},
                    {"EXCEPT", "a\n1\n"},
                    {"INTERSECT", "a\n3\n"}
            };
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                for (String[] setOp : setOps) {
                    final String op = setOp[0];
                    final String expected = setOp[1];
                    final String sql = "SELECT /*+ query_engine(batch) read_mode(io) parallel(1) */ a FROM t1 "
                            + op + " SELECT a FROM t2 ORDER BY -row_number() OVER (ORDER BY a)";

                    // Compile under LEGACY default: outermost query_engine(batch), read_mode(io), parallel(1) must all take effect!
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                        final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
                        try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                            Assert.assertTrue(op + ": expected QueryProgress", factory instanceof QueryProgress);
                            Assert.assertEquals(op + ": expected BATCH engine", QueryEngine.BATCH, ((QueryProgress) factory).getQueryEngine());
                            Assert.assertTrue(
                                    op + ": expected BATCH factory",
                                    StaleViewCheckFactory.unwrap(((QueryProgress) factory).getBaseFactory()) instanceof BatchRecordCursorFactory
                            );
                            Assert.assertEquals(1, compiler.getPlanHintsForTesting().getWorkerLimit());
                            Assert.assertTrue(compiler.getPlanHintsForTesting().isDeclared(SqlHints.PARALLEL_HINT));
                            TestUtils.assertEquals(expected, rowsOf(factory));
                        }
                    }
                    final String plan = explain(QueryEngine.LEGACY, sql);
                    Assert.assertTrue(op + "\n" + plan, plan.contains("| Id |"));
                    Assert.assertTrue(op + "\n" + plan, plan.contains("read: io"));
                    Assert.assertFalse(op + "\n" + plan, plan.contains(" ignored: "));
                }

                // Parenthesized first branch + computed set ORDER BY
                final String parenSql = "(SELECT /*+ query_engine(batch) read_mode(io) parallel(1) */ a FROM t1) "
                        + "UNION ALL SELECT a FROM t2 ORDER BY -row_number() OVER (ORDER BY a)";
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final String parenPlan = explain(QueryEngine.LEGACY, parenSql);
                Assert.assertTrue(parenPlan, parenPlan.contains("| Id |"));
                Assert.assertTrue(parenPlan, parenPlan.contains("read: io"));
                Assert.assertFalse(parenPlan, parenPlan.contains(" ignored: "));
                TestUtils.assertEquals("a\n3\n3\n2\n1\n", rows(QueryEngine.LEGACY, parenSql));

                // Inside a genuine subquery, those hints are NOT outermost and must still be reported as ignored.
                final String nestedSql = "SELECT * FROM ("
                        + "SELECT /*+ query_engine(batch) read_mode(io) parallel(1) */ a FROM t1 "
                        + "UNION ALL SELECT a FROM t2 ORDER BY -row_number() OVER (ORDER BY a))";
                final String nestedPlan = explain(QueryEngine.BATCH, nestedSql);
                TestUtils.assertContains(nestedPlan, "query_engine(batch) ignored: " + PlanHints.QUERY_ENGINE_NOT_OUTERMOST);
                TestUtils.assertContains(nestedPlan, "read_mode(io) ignored: " + PlanHints.READ_MODE_NOT_OUTERMOST);
                TestUtils.assertContains(nestedPlan, "parallel(1) ignored: only the outermost SELECT sets the threads of the statement");
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testSqlHintParserRejectsEmptyAndUnclosedQuotedNames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k INT)");
            execute("INSERT INTO a VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO b VALUES (11, 10), (12, 20)");

            final String query = " a.id aid, b.id bid FROM a JOIN b ON a.k = b.k ORDER BY aid, bid";
            final String expected = """
                    aid\tbid
                    1\t11
                    2\t12
                    """;

            final String[][] cases = {
                    // Empty quoted identifier "" must be rejected by SqlHintParser.isName (not accepted as a valid name).
                    {"leading(\"\")", "leading ignored: unexpected '\"\"'"},
                    {"leading(a@\"\")", "leading ignored: sub-query name expected after '@'"},
                    {"qb_name(\"\")", "qb_name ignored: unexpected '\"\"'"},
                    {"read_mode(io \"\")", "read_mode ignored: unexpected '\"\"'"},
                    {"runtime_filter((\"\" b))", "runtime_filter ignored: unexpected '\"\"'"},
                    // Unclosed quotes consume to end of hint block in SqlUtil.fetchNextHintToken and fail with ')' expected.
                    {"leading(\")", "leading ignored: ')' expected"},
                    {"leading(\"a)", "leading ignored: ')' expected"},
                    {"leading(a@\")", "leading ignored: ')' expected"},
                    {"leading(\"\"\")", "leading ignored: ')' expected"},
                    {"read_mode(io \")", "read_mode ignored: ')' expected"},
            };
            for (String[] testCase : cases) {
                final String sql = "SELECT /*+ " + testCase[0] + " */" + query;
                TestUtils.assertEquals(testCase[0], expected, rows(QueryEngine.BATCH, sql));
                final String plan = explain(QueryEngine.BATCH, sql);
                TestUtils.assertContains(plan, testCase[1]);
                TestUtils.assertContains(plan, "[position=");
            }
        });
    }

    @Test
    public void testSubplanSharingJoinScalarsPreservesObservedRemainder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sales (shop INT, amount LONG)");
            execute("INSERT INTO sales VALUES (1, 10), (1, 20), (2, 50), (3, 15), (4, 5)");
            execute("CREATE TABLE shops (shop INT, w INT)");
            execute("INSERT INTO shops VALUES (1, 1), (2, 2), (3, 3), (4, 4)");

            final AtomicInteger obsCalls = new AtomicInteger();
            registerObservedIntFunc("m1_share_obs", obsCalls);
            try {
                // M1-M3 (FilterPlan): observed remainder after scalar comparison must stay after the scalar join,
                // so m1_share_obs runs only on the 1 matching shop (shop=2), not on all 4 shops.
                final String filterSql = """
                        WITH totals AS (SELECT shop, sum(amount) amount FROM sales GROUP BY shop)
                        SELECT shop FROM totals
                        WHERE amount = (SELECT max(amount) FROM totals) AND m1_share_obs(shop) > 0
                        ORDER BY shop""";
                obsCalls.set(0);
                assertBatch(filterSql, "shop\n2\n");
                Assert.assertEquals("observed remainder must not run before scalar comparison in FilterPlan", 1, obsCalls.get());

                // M1-M3 (JoinPlan post-join filter): same check on a join's post-join filter.
                final String joinSql = """
                        WITH totals AS (SELECT shop, sum(amount) amount FROM sales GROUP BY shop)
                        SELECT t.shop FROM totals t JOIN shops s ON t.shop = s.shop
                        WHERE t.amount = (SELECT max(amount) FROM totals) AND m1_share_obs(s.w) > 0
                        ORDER BY t.shop""";
                obsCalls.set(0);
                assertBatch(joinSql, "shop\n2\n");
                Assert.assertEquals("observed remainder must not run before scalar comparison in JoinPlan", 1, obsCalls.get());
            } finally {
                unregisterFunc("m1_share_obs");
            }
        });
    }

    @Test
    public void testWindowCallReductionPreservesObservedSubqueriesAndAdminFact() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (id INT, x INT)");
                execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
                execute("CREATE TABLE secret (v INT)");
                execute("INSERT INTO secret VALUES (7)");

                // M1-M4 (a): observed calls inside empty-frame, un-ordered rank PARTITION BY, or current-row PARTITION BY must not be dropped.
                final AtomicInteger obsCalls = new AtomicInteger();
                registerObservedIntFunc("m1_win_obs", obsCalls);
                try {
                    // Inverted frame (hi < lo): folds to NULL without passing an invalid hi < lo frame to the native window kernel.
                    final String emptyFrameSql = """
                            SELECT id, sum(m1_win_obs(x)) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) s
                            FROM t ORDER BY id""";
                    obsCalls.set(0);
                    assertBatch(emptyFrameSql, """
                            id\ts
                            1\tnull
                            2\tnull
                            3\tnull
                            """);
                    Assert.assertEquals("inverted-frame must fold without invoking observed argument", 0, obsCalls.get());

                    // Non-inverted beyond-frame nth_value: WindowCallReduction must NOT drop observed calls.
                    final String nthBeyondFrameSql = """
                            SELECT id, nth_value(m1_win_obs(x), 5) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) nv
                            FROM t ORDER BY id""";
                    obsCalls.set(0);
                    assertBatch(nthBeyondFrameSql, """
                            id\tnv
                            1\tnull
                            2\tnull
                            3\tnull
                            """);
                    Assert.assertEquals("beyond-frame nth_value reduction must not drop observed call", 3, obsCalls.get());

                    // Unordered rank() with observed PARTITION BY: WindowCallReduction must NOT drop observed calls.
                    final String rankPartSql = """
                            SELECT id, rank() OVER (PARTITION BY m1_win_obs(x)) r
                            FROM t ORDER BY id""";
                    obsCalls.set(0);
                    assertBatch(rankPartSql, """
                            id\tr
                            1\t1
                            2\t1
                            3\t1
                            """);
                    Assert.assertEquals("rank() reduction must not drop observed PARTITION BY call", 3, obsCalls.get());

                    // Current-row frame with observed PARTITION BY: WindowCallReduction must NOT strip observed PARTITION BY.
                    final String currentRowPartSql = """
                            SELECT id, first_value(x) OVER (PARTITION BY m1_win_obs(x) ROWS BETWEEN CURRENT ROW AND CURRENT ROW) fv
                            FROM t ORDER BY id""";
                    obsCalls.set(0);
                    assertBatch(currentRowPartSql, """
                            id\tfv
                            1\t10
                            2\t20
                            3\t30
                            """);
                    Assert.assertEquals("current-row reduction must not drop observed PARTITION BY call", 3, obsCalls.get());
                } finally {
                    unregisterFunc("m1_win_obs");
                }

                // M1-M4 (b): view definition compile preserves CursorExpression / foldedSubqueries across window reduction.
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    execute("""
                            CREATE VIEW v_m1_m4_empty AS (
                                SELECT id, sum((x = (SELECT max(v) FROM secret))::INT) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) s
                                FROM t
                            )""");
                    final ViewDefinition viewEmpty = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v_m1_m4_empty"));
                    Assert.assertTrue(
                            "empty-frame window reduction must preserve secret table dependency in view",
                            viewEmpty.getDependencies().contains("secret")
                    );

                    execute("""
                            CREATE VIEW v_m1_m4_nth AS (
                                SELECT id, nth_value((x = (SELECT max(v) FROM secret))::INT, 5) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) nv
                                FROM t
                            )""");
                    final ViewDefinition viewNth = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v_m1_m4_nth"));
                    Assert.assertTrue(
                            "beyond-frame nth_value reduction must preserve secret table dependency in view",
                            viewNth.getDependencies().contains("secret")
                    );
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }

                // M1-M4 (c): administrativeFact preserved when WindowCallReduction folds empty-frame window call.
                registerAdminIntFunc("m1_win_admin");
                try {
                    assertViewMetadataSubqueryRejected(
                            "SELECT id, sum(m1_win_admin()) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) s FROM t",
                            "m1_win_admin"
                    );
                    assertViewMetadataSubqueryRejected(
                            "SELECT id, rank() OVER (PARTITION BY m1_win_admin()) r FROM t",
                            "m1_win_admin"
                    );
                    assertViewMetadataSubqueryRejected(
                            "SELECT id, sum(x) OVER (PARTITION BY m1_win_admin() ROWS BETWEEN CURRENT ROW AND CURRENT ROW) s FROM t",
                            "m1_win_admin"
                    );
                } finally {
                    unregisterFunc("m1_win_admin");
                }

                // M1-M4 (d): empty window frame with non-lifted scalar subquery must still execute the subquery.
                execute("CREATE TABLE two_rows (v INT)");
                execute("INSERT INTO two_rows VALUES (1), (2)");
                final String multiRowEmptyFrame = """
                        SELECT id, sum((x = (SELECT v FROM two_rows))::INT) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) s
                        FROM t ORDER BY id""";
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    assertQuery(multiRowEmptyFrame)
                            .withQueryEngine(qe)
                            .noLeakCheck()
                            .failsWith("scalar sub-query returned more than one row");
                }
                final String oneRowEmptyFrame = """
                        SELECT id, sum((x = (SELECT v FROM secret))::INT) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) s
                        FROM t ORDER BY id""";
                final String expectedNulls = """
                        id\ts
                        1\tnull
                        2\tnull
                        3\tnull
                        """;
                assertBatch(oneRowEmptyFrame, expectedNulls);
                assertQuery(oneRowEmptyFrame).withQueryEngine(QueryEngine.LEGACY).noLeakCheck().expectSize().returns(expectedNulls);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testUnusedLiftedScalarSubquerySafetyChecks() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (id INT)");
                execute("INSERT INTO t VALUES (1), (2)");
                execute("CREATE TABLE u (id INT, v INT)");
                execute("INSERT INTO u VALUES (1, 10), (2, 20)");
                execute("CREATE TABLE z (d DECIMAL(4, 2))");
                execute("INSERT INTO z VALUES (0.00m)");

                // 1. AS MATERIALIZED CTE inside an unread lifted scalar subquery must NOT be dropped.
                final String materializedSql = """
                        WITH m AS MATERIALIZED (SELECT count() c FROM u)
                        SELECT a FROM (SELECT id a, id = (SELECT c FROM m) b FROM t) ORDER BY a""";
                assertQuery(materializedSql)
                        .withQueryEngine(QueryEngine.BATCH)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Cross Join", "Table Scan", " u ")
                        .returns("a\n1\n2\n");
                assertQuery(materializedSql)
                        .withQueryEngine(QueryEngine.LEGACY)
                        .noLeakCheck()
                        .expectSize()
                        .returns("a\n1\n2\n");

                // 2. Shared CTE read inside an unread lifted scalar subquery must NOT corrupt or drop SharedReadPlan.
                final String sharedSql = """
                        WITH s AS (SELECT max(v) m FROM u)
                        SELECT a, d FROM (SELECT id a, id = (SELECT m FROM s) b, id < (SELECT m FROM s) d FROM t) ORDER BY a""";
                assertQuery(sharedSql)
                        .withQueryEngine(QueryEngine.BATCH)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("a\td\n1\ttrue\n2\ttrue\n");
                assertQuery(sharedSql)
                        .withQueryEngine(QueryEngine.LEGACY)
                        .noLeakCheck()
                        .expectSize()
                        .returns("a\td\n1\ttrue\n2\ttrue\n");

                // 3. Fallible expression (decimal division by zero) inside unread lifted scalar must NOT be dropped.
                final String fallibleSql = "SELECT a FROM (SELECT id a, id = (SELECT count() FROM z WHERE 1m / d > 0m) b FROM t)";
                assertQuery(fallibleSql)
                        .withQueryEngine(QueryEngine.BATCH)
                        .noLeakCheck()
                        .failsWith("Division by zero");

                // 3b. Seeded long_sequence (non-deterministic/re-seeding) inside unread lifted scalar must NOT be dropped,
                // while plain 1-arg long_sequence(2) IS safely dropped.
                final String seededSeqSql = "SELECT a FROM (SELECT id a, id = (SELECT count() FROM long_sequence(2, 1, 2)) b FROM t) ORDER BY a";
                assertQuery(seededSeqSql)
                        .withQueryEngine(QueryEngine.BATCH)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Cross Join", "long_sequence")
                        .returns("a\n1\n2\n");
                final String plainSeqSql = "SELECT a FROM (SELECT id a, id = (SELECT count() FROM long_sequence(2)) b FROM t) ORDER BY a";
                assertQuery(plainSeqSql)
                        .withQueryEngine(QueryEngine.BATCH)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanNotContaining("Cross Join", "long_sequence")
                        .returns("a\n1\n2\n");

                // 4. Unencodable ORDER BY NULL inside unread lifted scalar must NOT be dropped.
                final String orderByNullScalarSql = "SELECT a FROM (SELECT id a, (SELECT NULL n FROM u ORDER BY n LIMIT 1) IS NULL b FROM t)";
                assertQuery(orderByNullScalarSql)
                        .withQueryEngine(QueryEngine.BATCH)
                        .noLeakCheck()
                        .fails(0, "column type is not supported for order by: NULL");

                // 5. Nested multi-row scalar subquery inside unread lifted scalar must NOT be dropped.
                final String nestedMultiRowSql = "SELECT a FROM (SELECT id a, id = (SELECT count() FROM z WHERE 1 < (SELECT v FROM u)) b FROM t)";
                assertQuery(nestedMultiRowSql)
                        .withQueryEngine(QueryEngine.BATCH)
                        .noLeakCheck()
                        .failsWith("scalar sub-query returned more than one row");

                // 6. Unused unique LEFT JOIN containing ORDER BY NULL must NOT be dropped.
                final String unusedUniqueLeftJoinSql = "SELECT t.id FROM t LEFT JOIN (SELECT DISTINCT id, NULL n FROM u ORDER BY n) s ON t.id = s.id";
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    assertQuery(unusedUniqueLeftJoinSql)
                            .withQueryEngine(qe)
                            .noLeakCheck()
                            .fails(0, "column type is not supported for order by: NULL");
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testWindowMatchResolvesChainedIntraProjectionReferences() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE fact (id INT, k INT, v LONG)");
                execute("INSERT INTO fact VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 2, 15), (5, NULL, 7)");

                // M1-M5: chained intra-projection references (v + 1 -> a, a * 2 -> b, b + 3 -> c)
                // on both the outer side and the use_window subquery side, plus a filter on the chained column.
                final String sql = """
                        SELECT /*+ use_window(@q) */ p.id, p.c, q.sc
                        FROM (SELECT id, k, v + 1 a, a * 2 b, b + 3 c FROM fact) p
                        JOIN (
                            SELECT /*+ qb_name(q) */ k, sum(c) sc
                            FROM (SELECT k, v + 1 a, a * 2 b, b + 3 c FROM fact)
                            GROUP BY k
                        ) q ON p.k = q.k
                        ORDER BY p.id""";
                assertBatch(sql, """
                        id\tc\tsc
                        1\t25\t70
                        2\t45\t70
                        3\t15\t50
                        4\t35\t50
                        5\t19\t19
                        """);
                final String plan = explain(QueryEngine.BATCH, sql);
                Assert.assertFalse("use_window(@q) should rewrite chained intra-projection cleanly\n" + plan, plan.contains(" ignored: "));
                TestUtils.assertContains(plan, "Window");

                // With a WHERE filter on the 3rd-hop chained alias inside both sides.
                final String filteredSql = """
                        SELECT /*+ use_window(@q) */ p.id, p.c, q.sc
                        FROM (SELECT id, k, v + 1 a, a * 2 b, b + 3 c FROM fact) p
                        JOIN (
                            SELECT /*+ qb_name(q) */ k, sum(c) sc
                            FROM (SELECT k, v + 1 a, a * 2 b, b + 3 c FROM fact)
                            WHERE c > 15
                            GROUP BY k
                        ) q ON p.k = q.k
                        WHERE p.c > 15
                        ORDER BY p.id""";
                assertBatch(filteredSql, """
                        id\tc\tsc
                        1\t25\t70
                        2\t45\t70
                        4\t35\t35
                        5\t19\t19
                        """);
                final String filteredPlan = explain(QueryEngine.BATCH, filteredSql);
                Assert.assertFalse("use_window(@q) with filtered chained alias must not fail\n" + filteredPlan, filteredPlan.contains(" ignored: "));
                TestUtils.assertContains(filteredPlan, "Window");
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testUnreadLiftedScalarFunctionSourceSafety() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                // Runtime-fallible generate_series with step=0 via bind variable must NOT be dropped when unread.
                bindVariableService.clear();
                try {
                    bindVariableService.setLong(0, 0L);
                    final String zeroStepBindSql = "SELECT x FROM (SELECT 1 x, CASE WHEN (SELECT count() FROM generate_series(1L, 10L, $1)) >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))";
                    assertQuery(zeroStepBindSql).withQueryEngine(QueryEngine.BATCH).noLeakCheck().failsWith("step cannot be zero");

                    // Runtime-fallible long_sequence with non-integral VARCHAR bind variable must NOT be dropped when unread.
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "not_a_number");
                    final String badStrSeqSql = "SELECT x FROM (SELECT 1 x, CASE WHEN (SELECT count() FROM long_sequence($1)) >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))";
                    assertQuery(badStrSeqSql).withQueryEngine(QueryEngine.BATCH).noLeakCheck().failsWith("inconvertible value");
                } finally {
                    bindVariableService.clear();
                }

                // External data source (read_parquet) must NOT be dropped when unread.
                final String savedInputRoot = inputRoot;
                inputRoot = root;
                try {
                    writeParquetTable("pq_src", "SELECT x FROM long_sequence(3)", "lifted_pq.parquet");
                    final String extSql = "SELECT x FROM (SELECT 1 x, CASE WHEN (SELECT count() FROM read_parquet('lifted_pq.parquet')) >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))";
                    TestUtils.assertContains(explain(QueryEngine.BATCH, extSql), "read_parquet");
                    assertBatch(extSql, "x\n1\n");
                } finally {
                    inputRoot = savedInputRoot;
                }

                // Runtime-authorizing DISCLOSES_OBJECTS catalogue source must NOT be dropped when unread.
                final String catalogueSql = "SELECT x FROM (SELECT 1 x, CASE WHEN (SELECT count() FROM reader_pool()) >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))";
                TestUtils.assertContains(explain(QueryEngine.BATCH, catalogueSql), "reader_pool");
                assertBatch(catalogueSql, "x\n1\n");

                // Safe constant 1-arg long_sequence can still be pruned cleanly.
                final String safeSeqSql = "SELECT x FROM (SELECT 1 x, CASE WHEN (SELECT count() FROM long_sequence(2)) >= 0 THEN 1 ELSE 0 END y FROM long_sequence(1))";
                Assert.assertEquals(1, countOccurrences(explain(QueryEngine.BATCH, safeSeqSql), "Function Scan"));
                assertBatch(safeSeqSql, "x\n1\n");
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    private static void assertBatch(String sql, CharSequence expected) throws SqlException {
        TestUtils.assertEquals(sql, expected, rows(QueryEngine.BATCH, sql));
    }

    private static String explain(QueryEngine engineMode, String sql) throws SqlException {
        return rows(engineMode, "EXPLAIN " + sql);
    }

    private static String rowsOf(RecordCursorFactory factory) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }

    private static String rows(QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            final StringSink rows = new StringSink();
            printSql(sql, rows);
            return rows.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int from = 0;
        while ((from = haystack.indexOf(needle, from)) >= 0) {
            count++;
            from += needle.length();
        }
        return count;
    }

    private void assertViewMetadataSubqueryRejected(String sql, String functionName) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        sqlExecutionContext.setViewMetadataSubquery(true);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try {
                Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
                Assert.fail("expected administrative function " + functionName + " to be rejected in view PIVOT IN subquery");
            } catch (SqlException e) {
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        "administrative function cannot be used in view PIVOT IN subquery: " + functionName
                );
            }
        } finally {
            sqlExecutionContext.setViewMetadataSubquery(false);
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void inspectRuntimeFilterCatalog(String sql, CatalogCheck check) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            check.check(compiler.getRuntimeFilterCatalogForTesting());
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void registerAdminBoolFunc(String name) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
            @Override
            public int getExecutionRequirements() {
                return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
            }

            @Override
            public int getResultType(IntList argTypes) {
                return ColumnType.BOOLEAN;
            }

            @Override
            public String getSignature() {
                return name + "()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext ctx) {
                return BooleanConstant.TRUE;
            }
        }));
        engine.getFunctionFactoryCache().getFactories().put(name, descriptors);
    }

    private void registerAdminIntFunc(String name) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
            @Override
            public int getExecutionRequirements() {
                return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
            }

            @Override
            public int getResultType(IntList argTypes) {
                return ColumnType.INT;
            }

            @Override
            public String getSignature() {
                return name + "()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext ctx) {
                return IntConstant.newInstance(1);
            }
        }));
        engine.getFunctionFactoryCache().getFactories().put(name, descriptors);
    }

    private void registerObservedBoolFunc(String name, AtomicInteger calls) throws SqlException {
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
                return name + "(I)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext ctx) {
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
        engine.getFunctionFactoryCache().getFactories().put(name, descriptors);
    }

    private void registerObservedIntFunc(String name, AtomicInteger calls) throws SqlException {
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
                return ColumnType.INT;
            }

            @Override
            public String getSignature() {
                return name + "(I)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext ctx) {
                final Function arg = args.getQuick(0);
                return new IntFunction() {
                    @Override
                    public int getInt(Record rec) {
                        calls.incrementAndGet();
                        return arg.getInt(rec);
                    }
                };
            }
        }));
        engine.getFunctionFactoryCache().getFactories().put(name, descriptors);
    }

    private void unregisterFunc(String name) {
        engine.getFunctionFactoryCache().getFactories().remove(name);
    }

    private void writeParquetTable(String tableName, String selectSql, String fileName) throws Exception {
        execute("CREATE TABLE " + tableName + " AS (" + selectSql + ")");
        try (
                Path path = new Path();
                PartitionDescriptor pd = new PartitionDescriptor();
                TableReader reader = engine.getReader(tableName)
        ) {
            path.of(root).concat(fileName);
            PartitionEncoder.populateFromTableReader(reader, pd, 0);
            PartitionEncoder.encode(pd, path);
            Assert.assertTrue(Files.exists(path.$()));
        }
    }

    @FunctionalInterface
    private interface CatalogCheck {
        void check(RuntimeFilterCatalog catalog);
    }
}
