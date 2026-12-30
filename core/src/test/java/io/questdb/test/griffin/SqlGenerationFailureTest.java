/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
import io.questdb.griffin.GenerationFault;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

public class SqlGenerationFailureTest extends AbstractCairoTest {
    @Before
    public void assumeAssertionsEnabled() {
        Assume.assumeTrue("GenerationFault hooks require -ea", GenerationFault.class.desiredAssertionStatus());
    }

    @Test
    public void testAnchorConstruction() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final String sql = "SELECT ts, k, sum(v) OVER w s FROM t WINDOW w AS "
                        + "(PARTITION BY k ORDER BY ts ANCHOR EXPRESSION owned_long(v))";
                sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try {
                    assertFailure(compiler, sql, GenerationFault.WINDOW_ANCHOR);
                } finally {
                    sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.NONE);
                }
                fixture.assertAllClosedOnce();
                assertTable(compiler);
            }
        });
    }

    @Test
    public void testAsyncFilterAtomStats() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String sql = "SELECT v FROM t WHERE owned_long(length(v::STRING)) > 0";
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |* 0 | Filter       |       |       1 |
                                |  1 | └─Table Scan | t     |       1 |
                                ---------------------------------------
                                
                                  0 - filter: owned_long(length(v::STRING)) > 0
                                """)
                        .assertsPlanContaining("Async Filter workers:");
                fixture.assertAllClosedOnce();
                fixture.reset();
                assertFailure(compiler, sql, GenerationFault.FILTER_STATS);
                Assert.assertTrue("expected worker copies", fixture.longCount() > 1);
                fixture.assertAllClosedOnce();
                assertQuery(sql).withCompiler(compiler).noLeakCheck().returns("v\n10\n20\n");
            }
        });
    }

    @Test
    public void testAsyncFilterStats() throws Exception {
        assertOwnedFailure(GenerationFault.FILTER_STATS, "SELECT sum(v) FROM t WHERE owned_long(v) > 0");
    }

    @Test
    public void testAsyncJitFilterAtomStats() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tj (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO tj VALUES
                        ('a', 10, '2024-01-01'),
                        ('b', 20, '2024-01-02'),
                        ('a', 30, '2024-01-03')
                    """);
            drainWalQueue();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            final String sql = "SELECT v FROM tj WHERE s = 'a'";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |* 1 | └─Table Scan | tj    |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [v]
                                  1 - filter: s = 'a'
                                """)
                        .assertsPlanContaining("Async JIT Filter workers:");
                assertFailure(compiler, sql, GenerationFault.FILTER_STATS);
                assertQuery(sql).withCompiler(compiler).noLeakCheck().returns("v\n10\n30\n");
            }
        });
    }

    @Test
    public void testAsyncGroupByBeforeAtom() throws Exception {
        assertOwnedFailure(GenerationFault.GROUP_BY_BATCH, "SELECT sum(owned_long(length(v::STRING))) FROM t");
    }

    @Test
    public void testAsyncGroupByKeyedAtom() throws Exception {
        assertOwnedFailure(GenerationFault.KEYED_ATOM, "SELECT k, sum(owned_long(length(v::STRING))) FROM t");
    }

    @Test
    public void testAsyncGroupByNotKeyedAtom() throws Exception {
        assertOwnedFailure(GenerationFault.NOT_KEYED_ATOM, "SELECT sum(owned_long(length(v::STRING))) FROM t");
    }

    @Test
    public void testAsyncHorizonJoinProjectionAtom() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO trades VALUES ('2024-01-01T00:00:01', 'A', 10), ('2024-01-01T00:00:02', 'B', 20)");
            execute("INSERT INTO quotes VALUES ('2024-01-01T00:00:00', 'A', 1.5), ('2024-01-01T00:00:00', 'B', 2.5)");
            drainWalQueue();
            final boolean wasParallel = sqlExecutionContext.isParallelHorizonJoinEnabled();
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String sql = """
                    SELECT t.ts, t.sym, h.offset, q.bid
                    FROM trades t HORIZON JOIN quotes q ON (sym) LIST (0s) AS h
                    WHERE owned_long(t.v) > 0
                    """;
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .withBatchPlan("""
                                --------------------------------------------
                                | Id | Operation        | Table  | Workers |
                                --------------------------------------------
                                |  0 | Projection       |        |       1 |
                                |* 1 | └─Horizon Join   |        |       1 |
                                |* 2 |   ├─Filter       |        |       1 |
                                |  3 |   │ └─Table Scan | trades |       1 |
                                |  4 |   └─Table Scan   | quotes |       1 |
                                --------------------------------------------
                                
                                  0 - columns: [t.ts, t.sym, h.offset, q.bid]
                                  1 - offsets: [0s]
                                      condition: t.sym = q.sym
                                  2 - filter: owned_long(t.v) > 0
                                
                                Note
                                  - output ordered by ts
                                """)
                        .assertsPlanContaining("Async Horizon Join Projection workers:");
                fixture.assertAllClosedOnce();
                fixture.reset();
                assertFailure(compiler, sql, GenerationFault.HORIZON_JOIN_ATOM);
                Assert.assertTrue("expected the master filter", fixture.longCount() > 0);
                fixture.assertAllClosedOnce();
                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\tsym\toffset\tbid
                                2024-01-01T00:00:01.000000Z\tA\t0\t1.5
                                2024-01-01T00:00:02.000000Z\tB\t0\t2.5
                                """);
            } finally {
                sqlExecutionContext.setParallelHorizonJoinEnabled(wasParallel);
            }
        });
    }

    @Test
    public void testBooleanSubqueryWrapper() throws Exception {
        assertOwnedFailure(GenerationFault.SUBQUERY, "SELECT v FROM t WHERE (SELECT owned_long(v) > 0 FROM t LIMIT 1)");
    }

    @Test
    public void testFrameTrackingRollback() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                fixture.table("v", ColumnType.LONG);
                assertFailure(compiler, "SELECT sum(v) FROM owned_table(0)", GenerationFault.TRACK);
                fixture.assertAllClosedOnce();
                assertTable(compiler);
            }
        });
    }

    @Test
    public void testHashJoinGroupByGateConstruction() throws Exception {
        assertOwnedFailure(GenerationFault.HASH_JOIN_GATE, "SELECT count() n, sum(a.v) s FROM t a JOIN t b ON a.k = b.k AND owned_long(1) = 1");
    }

    @Test
    public void testHashJoinGroupByGateInstantiation() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // Each interval scan owns its bound. Failing either gate must release both scans.
            final String sql = """
                    SELECT count() n, sum(a.v) s FROM t a JOIN t b ON a.k = b.k AND owned_long(1) = 1
                    WHERE a.ts >= owned_long(0)::TIMESTAMP AND b.ts >= owned_long(0)::TIMESTAMP
                    """;
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // AsyncHashJoinGroupByRecordCursorFactory and gate-copy count are legacy SqlCodeGenerator internals
                if (!isBatchEngine()) {
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertFactoryInTree(factory, AsyncHashJoinGroupByRecordCursorFactory.class);
                    }
                    Assert.assertTrue("two bounds and both gates", fixture.longCount() >= 4);
                    fixture.assertAllClosedOnce();
                }
                fixture.assertLongInstantiationFaultSweep(compiler, sqlExecutionContext, sql);
                assertQuery(sql).withCompiler(compiler).noLeakCheck().noRandomAccess().expectSize().returns("n\ts\n2\t30\n");
            }
        });
    }

    @Test
    public void testScalarSubqueryWrapper() throws Exception {
        // Tests legacy GenerationFault.SUBQUERY hook in SqlCodeGenerator.
        withQueryEngine(QueryEngine.LEGACY, () -> {
            // LIMIT keeps the bound out of the scan so the projection instantiates the wrapper itself.
            assertOwnedFailure(GenerationFault.SUBQUERY, """
                    SELECT ts, count() FROM (SELECT * FROM t LIMIT 2)
                    SAMPLE BY 1d FROM (SELECT owned_long(v)::TIMESTAMP FROM t LIMIT 1)
                    """);
        });
    }

    @Test
    public void testVectorGroupByValueTypes() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // avg(DOUBLE) allocates its counters before the generator computes the value types.
            final String sql = "SELECT k, avg(d) a FROM t";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertFailure(compiler, sql, GenerationFault.VECTOR_TYPES);
                assertQuery(sql + " ORDER BY k").withCompiler(compiler).noLeakCheck().expectSize().returns("k\ta\n1\t1.5\n2\t2.5\n");
            }
        });
    }

    private static void assertFailure(SqlCompilerImpl compiler, String sql, GenerationFault fault) {
        final OutOfMemoryError error;
        fault.arm();
        try {
            // Legacy SqlCodeGenerator GenerationFault hooks only fire under QueryEngine.LEGACY
            final boolean isLegacyHook = fault != GenerationFault.WINDOW_ANCHOR && fault != GenerationFault.SUBQUERY;
            error = Assert.assertThrows(OutOfMemoryError.class, () -> {
                if (isLegacyHook) {
                    withQueryEngine(QueryEngine.LEGACY, () -> {
                        try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            Assert.fail("did not reach " + fault);
                        }
                    });
                } else {
                    try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.fail("did not reach " + fault);
                    }
                }
            });
        } finally {
            GenerationFault.disarm();
        }
        Assert.assertEquals(fault.name(), error.getMessage());
        Assert.assertEquals(0, error.getSuppressed().length);
    }

    private void assertOwnedFailure(GenerationFault fault, String sql) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertFailure(compiler, sql, fault);
                fixture.assertAllClosedOnce();
                if (fault == GenerationFault.GROUP_BY_BATCH || fault == GenerationFault.KEYED_ATOM || fault == GenerationFault.NOT_KEYED_ATOM) {
                    Assert.assertTrue("expected worker copies", fixture.longCount() > 1);
                }
                assertTable(compiler);
            }
        });
    }

    private void assertTable(SqlCompilerImpl compiler) throws Exception {
        assertQuery("SELECT v FROM t").withCompiler(compiler).noLeakCheck().expectSize().returns("v\n10\n20\n");
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (k INT, v LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO t VALUES (1, 10, 1.5, '2024-01-01'), (2, 20, 2.5, '2024-01-02')");
        drainWalQueue();
    }
}
