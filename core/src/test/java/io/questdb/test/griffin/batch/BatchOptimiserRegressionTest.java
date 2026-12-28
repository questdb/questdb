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

import io.questdb.Metrics;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Targeted batch optimiser regression tests for fallible SYMBOL aggregate filters,
 * observed-function filter pushdown barriers, and negative-limit FILL reversal.
 */
public class BatchOptimiserRegressionTest extends AbstractCairoTest {

    @After
    @Override
    public void tearDown() throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        super.tearDown();
    }

    @Test
    public void testFallibleSymbolExpressionInsideAggregateFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sym_t (k INT, s STRING, sym1 SYMBOL, sym2 SYMBOL)");
            execute("""
                    INSERT INTO sym_t VALUES
                    (1, 'bad', 'a1', 'b1'),
                    (1, '42',  'a2', 'b2'),
                    (1, '7',   'a3', 'b3'),
                    (1, NULL,  'a4', 'b4'),
                    (2, 'bad', 'c1', 'd1'),
                    (2, '-5',  'c2', 'd2'),
                    (2, '9',   'c3', 'd3'),
                    (3, 'bad', 'e1', 'f1')
                    """);

            // Serial execution: fallible SYMBOL argument (DECIMAL cast throws on 'bad') must not be hoisted out of FILTER
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT first((s::DECIMAL(10, 2)::STRING)::SYMBOL) FILTER (WHERE s != 'bad') a,"
                        + " last((s::DECIMAL(10, 2)::STRING)::SYMBOL) FILTER (WHERE s != 'bad') b FROM sym_t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                a\tb
                                42.00\t9.00
                                """);

                assertQuery("SELECT k, first((s::DECIMAL(10, 2)::STRING)::SYMBOL) FILTER (WHERE s != 'bad') a,"
                        + " last((s::DECIMAL(10, 2)::STRING)::SYMBOL) FILTER (WHERE s != 'bad') b"
                        + " FROM sym_t GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                k\ta\tb
                                1\t42.00\t
                                2\t-5.00\t9.00
                                3\t\t
                                """);

                // Thread-safe fallible CASE returning SYMBOL inside FILTER
                assertQuery("SELECT k, first(CASE WHEN s::DECIMAL(10, 2) > 0m THEN sym1 ELSE sym2 END) FILTER (WHERE s != 'bad') a,"
                        + " last(CASE WHEN s::DECIMAL(10, 2) > 0m THEN sym1 ELSE sym2 END) FILTER (WHERE s != 'bad') b"
                        + " FROM sym_t GROUP BY k ORDER BY k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                k\ta\tb
                                1\ta2\tb4
                                2\td2\tc3
                                3\t\t
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }

            // Unfiltered fallible SYMBOL argument genuinely fails on 'bad' on both engines
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    printSql("SELECT first((s::DECIMAL(10, 2)::STRING)::SYMBOL) FROM sym_t", new StringSink());
                    Assert.fail("expected ImplicitCastException on " + queryEngine);
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible");
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }

            // Multi-worker parallel execution across many rows must remain safe and match LEGACY
            try (WorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST)) {
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    engine.execute("""
                            CREATE TABLE sym_big AS (
                                SELECT
                                    (x % 5)::INT k,
                                    CASE WHEN x % 3 = 0 THEN 'bad' ELSE (x % 7 - 3)::STRING END s,
                                    ('p' || (x % 4))::SYMBOL sym1,
                                    ('n' || (x % 4))::SYMBOL sym2
                                FROM long_sequence(10_000)
                            )""", context);
                    for (String sql : new String[]{
                            "SELECT k, first((s::DECIMAL(10, 2)::STRING)::SYMBOL) FILTER (WHERE s != 'bad') a, last((s::DECIMAL(10, 2)::STRING)::SYMBOL) FILTER (WHERE s != 'bad') b FROM sym_big GROUP BY k ORDER BY k",
                            "SELECT k, first(CASE WHEN s::DECIMAL(10, 2) > 0m THEN sym1 ELSE sym2 END) FILTER (WHERE s != 'bad') a, last(CASE WHEN s::DECIMAL(10, 2) > 0m THEN sym1 ELSE sym2 END) FILTER (WHERE s != 'bad') b FROM sym_big GROUP BY k ORDER BY k"
                    }) {
                        context.setQueryEngine(QueryEngine.LEGACY);
                        final String expected = TestUtils.printSqlToString(engine, context, sql, new StringSink()).toString();
                        context.setQueryEngine(QueryEngine.BATCH);
                        final String actual = TestUtils.printSqlToString(engine, context, sql, new StringSink()).toString();
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testObservedFilterNotPushedBelowDistinctLatestOnOrSetBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE obs_t (ts TIMESTAMP, k INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO obs_t VALUES
                    ('2024-01-01T00:00:01', 1, 'a'),
                    ('2024-01-01T00:00:02', 1, 'a'),
                    ('2024-01-01T00:00:03', 1, 'a'),
                    ('2024-01-01T00:00:04', 2, 'b'),
                    ('2024-01-01T00:00:05', 2, 'b'),
                    ('2024-01-01T00:00:06', 0, 'c'),
                    ('2024-01-01T00:00:07', 0, 'c')
                    """);
            execute("CREATE TABLE obs_t2 (k INT)");
            execute("INSERT INTO obs_t2 VALUES (1), (1), (2), (3)");

            final AtomicInteger intCalls = new AtomicInteger();
            final AtomicInteger symCalls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> intDesc = new ObjList<>();
            intDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "obs_int(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            intCalls.incrementAndGet();
                            return arg.getInt(rec) >= 1;
                        }
                    };
                }
            }));
            final ObjList<FunctionFactoryDescriptor> symDesc = new ObjList<>();
            symDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "obs_sym(K)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new ObsSymFunction(arg, symCalls);
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_int", intDesc);
            engine.getFunctionFactoryCache().getFactories().put("obs_sym", symDesc);
            try {
                // DISTINCT: 7 input rows, 3 distinct keys -> obs_int must be invoked 3 times (not 7),
                // and a trailing conjunct (k > 1) must not reorder ahead of obs_int.
                assertObservedParity(intCalls, 3, "SELECT k FROM (SELECT DISTINCT k FROM obs_t) WHERE obs_int(k) ORDER BY k");
                assertObservedParity(intCalls, 3, "SELECT k FROM (SELECT DISTINCT k FROM obs_t) WHERE obs_int(k) AND k > 1 ORDER BY k");

                // LATEST ON: 7 input rows, 3 distinct symbols -> obs_sym must be invoked 3 times (not 7).
                assertObservedParity(symCalls, 3, "SELECT s FROM (SELECT ts, s FROM obs_t LATEST ON ts PARTITION BY s) WHERE obs_sym(s) ORDER BY s");
                assertObservedParity(symCalls, 3, "SELECT s FROM (SELECT ts, s FROM obs_t LATEST ON ts PARTITION BY s) WHERE obs_sym(s) AND s != 'b' ORDER BY s");

                // Same-type set operations: obs_int must stay above UNION / INTERSECT / EXCEPT / UNION ALL
                // UNION has 4 distinct keys (0, 1, 2, 3), NOT 7 + 4 = 11 branch rows.
                assertObservedParity(intCalls, 4, "SELECT k FROM (SELECT k FROM obs_t UNION SELECT k FROM obs_t2) WHERE obs_int(k) ORDER BY k");
                assertObservedParity(intCalls, 4, "SELECT k FROM (SELECT k FROM obs_t UNION SELECT k FROM obs_t2) WHERE obs_int(k) AND k = 2 ORDER BY k");
                // INTERSECT has 2 rows (1, 2)
                assertObservedParity(intCalls, 2, "SELECT k FROM (SELECT k FROM obs_t INTERSECT SELECT k FROM obs_t2) WHERE obs_int(k) ORDER BY k");
                // EXCEPT has 1 row (0)
                assertObservedParity(intCalls, 1, "SELECT k FROM (SELECT k FROM obs_t EXCEPT SELECT k FROM obs_t2) WHERE obs_int(k) ORDER BY k");
                // UNION ALL has 11 rows; k = 2 must not push ahead of obs_int(k)
                assertObservedParity(intCalls, 11, "SELECT k FROM (SELECT k FROM obs_t UNION ALL SELECT k FROM obs_t2) WHERE obs_int(k) AND k = 2 ORDER BY k");
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_int");
                engine.getFunctionFactoryCache().getFactories().remove("obs_sym");
            }
        });
    }

    @Test
    public void testObservedFilterBarrierAcrossJoinPlanPaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ja (id INT, k INT, v INT, w INT, s STRING)");
            execute("CREATE TABLE jb (id INT, k INT, m INT, v INT, w INT)");
            execute("CREATE TABLE jc (id INT, m INT, v INT)");
            execute("CREATE TABLE jc4 (id INT, m INT, v INT)");
            execute("CREATE TABLE jd (id INT, v INT)");
            execute("CREATE TABLE jempty (id INT)");
            execute("INSERT INTO ja VALUES (1, 10, 1, 100, '1'), (2, 20, 2, 200, 'bad'), (3, 30, 1, 300, '3'), (4, 40, 2, 400, '4')");
            execute("INSERT INTO jb VALUES (1, 10, 100, 1, 1), (1, 10, 100, 2, 2), (2, 20, 200, 1, 1), (3, 30, 300, 2, 2)");
            execute("INSERT INTO jc VALUES (1, 100, 1), (2, 200, 2), (3, 300, 1)");
            execute("INSERT INTO jc4 VALUES (1, 100, 1), (2, 200, 2), (3, 300, 1), (4, 400, 2)");
            execute("INSERT INTO jd VALUES (1, 1), (2, 2), (3, 3), (4, 4)");

            final AtomicInteger intCalls = new AtomicInteger();
            final IntList observedArgs = new IntList();
            final ObjList<FunctionFactoryDescriptor> intDesc = new ObjList<>();
            intDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "obs_int(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            final int value = arg.getInt(rec);
                            synchronized (observedArgs) {
                                observedArgs.add(value);
                            }
                            intCalls.incrementAndGet();
                            return value != 2;
                        }
                    };
                }
            }));
            final AtomicInteger valCalls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> valDesc = new ObjList<>();
            valDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "obs_val(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new IntFunction() {
                        @Override
                        public int getInt(Record rec) {
                            valCalls.incrementAndGet();
                            return arg.getInt(rec);
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_int", intDesc);
            engine.getFunctionFactoryCache().getFactories().put("obs_val", valDesc);
            try {
                // 1. INNER JOIN wrapped subquery (pushSingleSourceJoinFilter + deriveTransitiveFiltersFromPushedPredicate + deriveEquivalentPushedFilters):
                // 4 joined rows must all reach obs_int with post-join multiset [1, 1, 2, 3] (NOT pre-join ja [1, 2, 3, 4]).
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bw FROM (SELECT a.id aid, b.w bw FROM ja a JOIN jb b ON a.id = b.id) WHERE obs_int(aid) AND bw = 1 ORDER BY aid, bw",
                        1, 1, 2, 3);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bid FROM (SELECT a.id aid, b.id bid FROM ja a JOIN jb b ON a.id = b.id) WHERE obs_int(aid) AND aid = 1 ORDER BY aid, bid",
                        1, 1, 2, 3);

                // Direct WHERE on INNER JOIN (JoinOrdering.place + pushSingleSourceJoinFilter + collectTransitiveFacts):
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a JOIN jb b ON a.id = b.id WHERE obs_int(b.id) AND b.id = 1 ORDER BY a.id, b.w",
                        1, 1, 2, 3);
                // Trailing b.id = 1 after obs_int(a.id): must evaluate post-join [1, 1, 2, 3], NOT pre-join ja [1, 2, 3, 4].
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a JOIN jb b ON a.id = b.id WHERE obs_int(a.id) AND b.id = 1 ORDER BY a.id, b.w",
                        1, 1, 2, 3);

                // 2. LEFT JOIN WHERE (JoinOrdering.place + reduceSteps / reduceFilteredSteps + NullExtendedFilterCopy):
                // 5 LEFT JOIN rows [1, 1, 2, 3, 4] (including NULL-extended id=4) must all reach obs_int;
                // trailing b.v = 1 must NOT reduce LEFT JOIN to INNER JOIN.
                final String leftWrapped = "SELECT aid, bv FROM (SELECT a.id aid, b.v bv FROM ja a LEFT JOIN jb b ON a.id = b.id) WHERE obs_int(aid) AND bv = 1 ORDER BY aid, bv";
                assertObservedArgsParity(intCalls, observedArgs, leftWrapped, 1, 1, 2, 3, 4);
                TestUtils.assertContains(batchExplain(leftWrapped), "Hash Left Join");

                final String leftDirectB = "SELECT a.id, b.v FROM ja a LEFT JOIN jb b ON a.id = b.id WHERE obs_int(b.id) AND b.v = 1 ORDER BY a.id, b.v";
                assertObservedParity(intCalls, 5, leftDirectB);
                TestUtils.assertContains(batchExplain(leftDirectB), "Hash Left Join");

                final String leftDirectA = "SELECT a.id, b.v FROM ja a LEFT JOIN jb b ON a.id = b.id WHERE obs_int(a.id) AND b.v = 1 ORDER BY a.id, b.v";
                assertObservedArgsParity(intCalls, observedArgs, leftDirectA, 1, 1, 2, 3, 4);
                TestUtils.assertContains(batchExplain(leftDirectA), "Hash Left Join");

                // 3. JoinOrdering.place(): observed WHERE on single side must NOT push into step[0] or slaveFilter.
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id FROM ja a JOIN jempty e ON a.id = e.id WHERE obs_int(a.id) ORDER BY a.id");
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id FROM jempty e JOIN ja a ON e.id = a.id WHERE obs_int(a.id) ORDER BY a.id");
                // Trailing WHERE targeting earlier steps must NOT run ahead of earlier observed WHERE or ON conjuncts.
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a JOIN jb b ON a.id = b.id WHERE obs_int(a.id + b.id) AND a.w = 100 ORDER BY a.id, b.w",
                        2, 2, 4, 6);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(b.v) WHERE a.k = 10 ORDER BY a.id, b.w",
                        1, 1, 2, 2);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w, c.id cid FROM ja a JOIN jb b ON a.id = b.id JOIN jc c ON b.m = c.m WHERE obs_int(c.id) AND a.v < b.v ORDER BY a.id, b.w, cid",
                        1, 1, 2, 3);

                // 4. LEFT JOIN ON (pushOuterStepFilter + hasObservedOn + NullExtendedFilterCopy):
                // 4 key-matched pairs must all reach obs_int(b.v) before b.w = 1 (in ON or in WHERE).
                final String leftOn = "SELECT a.id, b.w FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(b.v) AND b.w = 1 ORDER BY a.id, b.w";
                assertObservedExactLegacyParity(intCalls, 4, leftOn);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(b.v) WHERE b.w = 1 ORDER BY a.id, b.w",
                        1, 1, 2, 2);

                // 5. keySteps + JoinKeyProjection + StepKeyProjection: trailing equality after obs_int must NOT promote into a hash join key (16 pairs).
                assertObservedParity(intCalls, 16,
                        "SELECT a.id, b.id bid FROM ja a LEFT JOIN jb b ON true WHERE b.id IS NOT NULL AND obs_int(a.id + b.id) AND a.k = b.k ORDER BY a.id, bid");
                assertObservedParity(intCalls, 16,
                        "SELECT aid, bid FROM (SELECT a.id aid, a.k ak, b.id bid, b.k bk FROM ja a CROSS JOIN jb b) WHERE obs_int(aid + bid) AND ak = bk ORDER BY aid, bid");
                assertObservedExactLegacyParity(intCalls, 16,
                        "SELECT a.id, b.id bid FROM ja a CROSS JOIN jb b WHERE obs_int(a.id + b.id) AND a.k + 0 = b.k ORDER BY a.id, bid");
                assertObservedExactLegacyParity(intCalls, 16,
                        "SELECT a.id, b.id bid FROM ja a LEFT JOIN jb b ON obs_int(a.id + b.id) AND a.k + 0 = b.k ORDER BY a.id, bid");
                assertObservedExactLegacyParity(intCalls, 16,
                        "SELECT aid, bid FROM (SELECT a.id aid, a.k ak, b.id bid, b.k bk FROM ja a CROSS JOIN jb b) WHERE obs_int(aid + bid) AND ak + 0 = bk ORDER BY aid, bid");

                // 6. pushKeySubstitutedConjuncts: trailing a.id + b.w = 2 must NOT rewrite to b.id + b.w = 2 and push into jb.
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a JOIN jb b ON a.id = b.id WHERE obs_int(a.id + b.w) AND a.id + b.w = 2 ORDER BY a.id, b.w",
                        2, 3, 3, 5);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bw FROM (SELECT a.id aid, b.w bw FROM ja a JOIN jb b ON a.id = b.id) WHERE obs_int(aid + bw) AND aid + bw = 2 ORDER BY aid, bw",
                        2, 3, 3, 5);

                // 7. 3-way JOIN hoisting (hoistEarlierJoinConjuncts via pushDownFilterIntoJoin, pushStepFilters, pushOuterStepFilter):
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bw, cid FROM (SELECT a.id aid, a.v av, b.v bv, b.w bw, c.id cid FROM ja a JOIN jb b ON a.id = b.id JOIN jc c ON b.m = c.m) WHERE obs_int(cid) AND av < bv ORDER BY aid, bw, cid",
                        1, 1, 2, 3);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w, c.id cid FROM ja a JOIN jb b ON a.id = b.id RIGHT JOIN jc c ON b.m = c.m WHERE a.id IS NOT NULL AND obs_int(c.id) AND a.v < b.v ORDER BY a.id, b.w, cid",
                        1, 1, 2, 3);
                assertObservedExactLegacyParity(intCalls, 4,
                        "SELECT a.id, b.w, c.id cid FROM ja a JOIN jb b ON a.id = b.id RIGHT JOIN jc c ON b.m = c.m AND obs_int(a.id + b.id) AND a.v < b.v ORDER BY a.id, b.w, cid");

                // 8. deriveBranchFilters (intra-conjunction and cross-step over observed ON):
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a JOIN jb b ON a.id = b.id WHERE obs_int(a.id + b.id) AND ((a.k = 10 AND b.w = 1) OR (a.k = 30 AND b.w = 2)) ORDER BY a.id, b.w",
                        2, 2, 4, 6);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a JOIN jb b ON a.id = b.id WHERE (obs_int(a.id + b.id) AND a.k = 10 AND b.w = 1) OR (a.k = 30 AND b.w = 2) ORDER BY a.id, b.w",
                        2, 2, 4, 6);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(a.id + b.id) WHERE (a.k = 10 AND b.w IS NULL) OR (a.k = 30 AND b.w = 2) ORDER BY a.id, b.w",
                        2, 2, 4, 6);

                // 9. FilterPushdown.pushDownFilterIntoJoin(): outer non-observed WHERE over inner JoinPlan carrying observed WHERE or ON.
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bw FROM (SELECT a.id aid, b.w bw FROM ja a JOIN jb b ON a.id = b.id WHERE obs_int(a.id)) WHERE bw = 1 ORDER BY aid, bw",
                        1, 1, 2, 3);
                final String outerOverObservedLeft = "SELECT aid, bv FROM (SELECT a.id aid, b.v bv FROM ja a LEFT JOIN jb b ON a.id = b.id WHERE obs_int(a.id)) WHERE bv = 1 ORDER BY aid, bv";
                assertObservedArgsParity(intCalls, observedArgs, outerOverObservedLeft, 1, 1, 2, 3, 4);
                TestUtils.assertContains(batchExplain(outerOverObservedLeft), "Hash Left Join");
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bw FROM (SELECT a.id aid, b.w bw FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(b.v)) WHERE bw = 1 ORDER BY aid, bw",
                        1, 1, 2, 2);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bid FROM (SELECT a.id aid, b.id bid FROM ja a JOIN jb b ON a.id = b.id WHERE obs_int(a.id + b.id)) WHERE aid = 1 ORDER BY aid, bid",
                        2, 2, 4, 6);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bw, cid FROM (SELECT a.id aid, a.v av, b.v bv, b.w bw, c.id cid FROM ja a JOIN jb b ON a.id = b.id JOIN jc c ON b.m = c.m WHERE obs_int(c.id)) WHERE av < bv ORDER BY aid, bw, cid",
                        1, 1, 2, 3);
                // Middle step has observed ON (0 <= obsPos < lastInput): outer av < bv must NOT hoist to step 1 ahead of step 1's ON.
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bw, cid FROM (SELECT a.id aid, a.v av, b.v bv, b.w bw, c.id cid FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(a.id + b.id) JOIN jc c ON a.id = c.id) WHERE av < bv ORDER BY aid, bw, cid",
                        2, 2, 4, 6);

                // 10. Cross-step FilterPushdown (pushStepFilters, filterReducedStep guard order, 4-table reduceFilteredSteps):
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.w, c.id cid FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(a.id + b.id) JOIN jc c ON a.id = c.id AND a.w = 100 ORDER BY a.id, b.w, cid",
                        2, 2, 4, 6);
                // obs_int(a.id) returns false for id=2, guarding both 1/(a.id - 2) > 0 and fallible a.s::INT > 0 ('bad' on id=2).
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.v FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(a.id) AND (1 / (a.id - 2) > 0) WHERE b.v = 1 ORDER BY a.id, b.v",
                        1, 1, 2, 3);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.v FROM ja a LEFT JOIN jb b ON a.id = b.id AND obs_int(a.id) AND (a.s::INT > 0) WHERE b.v = 1 ORDER BY a.id, b.v",
                        1, 1, 2, 3);
                // 4-table reduceFilteredSteps across intermediate observed ON on jc4:
                // b.v + d.id > 0 must NOT reduce earlier LEFT JOIN jb ahead of jc4's observed ON (5 pairs incl. id=4 -> [2, 2, 4, 6, 8]).
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT a.id, b.v, c.id cid, d.id did FROM ja a LEFT JOIN jb b ON a.id = b.id LEFT JOIN jc4 c ON a.id = c.id AND obs_int(a.id + c.id) JOIN jd d ON a.id = d.id WHERE b.v + d.id > 0 ORDER BY a.id, b.v, cid, did",
                        2, 2, 4, 6, 8);

                // 11. NullExtendedFilterCopy: outer FilterPlan with bind variable ($1 = 2) over subquery LEFT JOIN with inner observed WHERE.
                bindVariableService.clear();
                bindVariableService.setInt(0, 2);
                assertObservedArgsParity(intCalls, observedArgs,
                        "SELECT aid, bv FROM (SELECT a.id aid, b.v bv FROM ja a LEFT JOIN jb b ON a.id = b.id WHERE obs_int(a.id + coalesce(b.v, 0))) WHERE coalesce(bv, $1) = 1 ORDER BY aid, bv",
                        2, 3, 3, 4, 5);
                bindVariableService.clear();

                // 12. SemiJoinPlacement: observed EXISTS must NOT move ahead of b; non-observed EXISTS must NOT move across/into an observed step.
                execute("CREATE TABLE ja_s (id INT, v INT)");
                execute("CREATE TABLE jb_s (id INT)");
                execute("CREATE TABLE jc_s (id INT)");
                execute("INSERT INTO ja_s VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
                execute("INSERT INTO jb_s VALUES (1), (2)");
                execute("INSERT INTO jc_s VALUES (1), (2), (3), (4), (5)");
                final String obsSemiOn = "SELECT /*+ leading(a b) */ a.id FROM ja_s a JOIN jb_s b ON a.id = b.id WHERE EXISTS (SELECT 1 FROM jc_s c WHERE c.id = a.id AND obs_int(a.v + c.id)) ORDER BY a.id";
                assertBatchObservedArgs(intCalls, observedArgs, "id\n2\n", obsSemiOn, 2, 4);
                final String obsSemiOnPlan = batchExplain(obsSemiOn);
                Assert.assertTrue(obsSemiOnPlan, obsSemiOnPlan.indexOf("Hash Semi Join") < obsSemiOnPlan.indexOf("Hash Join"));
                assertBatchObservedArgs(intCalls, observedArgs, "id\n1\n",
                        "SELECT /*+ leading(a b) */ a.id FROM ja_s a LEFT JOIN jb_s b ON a.id = b.id AND obs_int(a.id + b.id) WHERE EXISTS (SELECT 1 FROM jc_s c WHERE c.id = a.id AND c.id = 1) ORDER BY a.id",
                        2, 4);
                assertBatchObservedArgs(intCalls, observedArgs, "id\n",
                        "SELECT /*+ leading(a b) */ a.id FROM ja_s a JOIN jb_s b ON a.id = b.id AND obs_int(a.id + b.id) WHERE EXISTS (SELECT 1 FROM jc_s c WHERE c.id = b.id AND c.id = 1) ORDER BY a.id",
                        2, 4);

                // 13. SemiJoinReduction: filtered dimension joined to GROUP BY with observed aggregate, observed filter, or observed inputJoin step.
                execute("CREATE TABLE sjr_dim (k INT, tag INT)");
                execute("CREATE TABLE sjr_fact (k INT, v INT)");
                execute("CREATE TABLE sjr_extra (k INT, w INT)");
                execute("INSERT INTO sjr_dim VALUES (1, 1), (2, 2), (3, 2), (4, 2)");
                execute("INSERT INTO sjr_fact VALUES (1, 10), (1, 11), (2, 20), (2, 21), (3, 30), (3, 31), (4, 40), (4, 41), (5, 50), (5, 51)");
                execute("INSERT INTO sjr_extra VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
                assertObservedExactLegacyParity(valCalls, 10,
                        "SELECT d.k, g.s FROM (SELECT k FROM sjr_dim WHERE tag = 1) d JOIN (SELECT k, sum(obs_val(v)) s FROM sjr_fact GROUP BY k) g ON d.k = g.k ORDER BY d.k");
                assertObservedExactLegacyParity(intCalls, 10,
                        "SELECT d.k, g.c FROM (SELECT k FROM sjr_dim WHERE tag = 99) d JOIN (SELECT k, count() c FROM sjr_fact WHERE obs_int(v) GROUP BY k) g ON d.k = g.k ORDER BY d.k");
                assertObservedExactLegacyParity(intCalls, 10,
                        "SELECT d.k, g.c FROM (SELECT k FROM sjr_dim WHERE tag = 1) d JOIN (SELECT f.k, count() c FROM sjr_fact f JOIN sjr_extra e ON f.k = e.k WHERE obs_int(f.v + e.w) GROUP BY f.k) g ON d.k = g.k ORDER BY d.k");
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_int");
                engine.getFunctionFactoryCache().getFactories().remove("obs_val");
            }
        });
    }

    @Test
    public void testNegativeLimitFillDoesNotShareOrReexecuteSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fill_t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO fill_t VALUES
                    ('2024-01-01T00:00:00', 10),
                    ('2024-01-01T02:00:00', 20),
                    ('2024-01-01T04:00:00', 30)
                    """);

            final AtomicInteger limitCalls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> limitDesc = new ObjList<>();
            limitDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.RUNTIME_CONSTANT;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.LONG;
                }

                @Override
                public String getSignature() {
                    return "obs_limit()";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    return new LongFunction() {
                        @Override
                        public long getLong(Record rec) {
                            limitCalls.incrementAndGet();
                            return 2L;
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_limit", limitDesc);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                // M3: LIMIT -(CASE WHEN (SELECT ...) ...) and LIMIT -(obs_limit()) over SAMPLE BY FILL must NOT
                // share a CursorExpression or observed expression across inner and outer LimitPlans (executes once).
                for (String limitSql : new String[]{
                        "SELECT ts, count() c FROM fill_t SAMPLE BY 1h FILL(0) LIMIT -(CASE WHEN (SELECT obs_limit() = 2) THEN 2 ELSE 3 END)",
                        "SELECT ts, count() c FROM fill_t SAMPLE BY 1h FILL(0) LIMIT -(obs_limit())"
                }) {
                    final StringSink expected = new StringSink();
                    limitCalls.set(0);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    printSql(limitSql, expected);
                    final int legacyCalls = limitCalls.get();

                    final StringSink actual = new StringSink();
                    limitCalls.set(0);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    printSql(limitSql, actual);
                    final int batchCalls = limitCalls.get();
                    final StringSink explainSink = new StringSink();
                    printSql("EXPLAIN " + limitSql, explainSink);
                    sqlExecutionContext.setQueryEngine(previous);

                    TestUtils.assertEquals(limitSql, expected, actual);
                    Assert.assertEquals(limitSql + " (BATCH calls)", 1, batchCalls);
                    Assert.assertEquals(limitSql + " (LEGACY calls)", legacyCalls, batchCalls);
                    if (limitSql.contains("SELECT obs_limit()")) {
                        TestUtils.assertContains(explainSink, "Subquery #");
                    }
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_limit");
                sqlExecutionContext.setQueryEngine(previous);
            }

            // Bind variable LIMIT -$1 over SAMPLE BY FILL works across repeated executions with distinct bind values
            final String bindLimit = "SELECT ts, count() c FROM fill_t SAMPLE BY 1h FILL(0) LIMIT -$1";
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                bindVariableService.clear();
                bindVariableService.setLong(0, 2L);
                assertQuery(bindLimit)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                ts\tc
                                2024-01-01T03:00:00.000000Z\t0
                                2024-01-01T04:00:00.000000Z\t1
                                """);

                bindVariableService.clear();
                bindVariableService.setLong(0, 3L);
                assertQuery(bindLimit)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                ts\tc
                                2024-01-01T02:00:00.000000Z\t1
                                2024-01-01T03:00:00.000000Z\t0
                                2024-01-01T04:00:00.000000Z\t1
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private void assertBatchObservedArgs(AtomicInteger counter, IntList observedArgs, String expectedOutput, String sql, int... expectedSortedArgs) throws Exception {
        final StringSink actual = new StringSink();
        counter.set(0);
        synchronized (observedArgs) {
            observedArgs.clear();
        }
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            printSql(sql, actual);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
        final int batchCalls = counter.get();
        final IntList actualSorted = new IntList();
        synchronized (observedArgs) {
            actualSorted.addAll(observedArgs);
        }
        sortInts(actualSorted);
        final IntList expectedList = new IntList();
        for (int v : expectedSortedArgs) {
            expectedList.add(v);
        }

        TestUtils.assertEquals(sql, expectedOutput, actual);
        if (expectedSortedArgs.length != batchCalls) {
            Assert.assertEquals(sql + " (BATCH calls)\n" + batchExplain(sql), expectedSortedArgs.length, batchCalls);
        }
        Assert.assertEquals(sql + " (BATCH observed args)", expectedList, actualSorted);
    }

    private void assertObservedArgsParity(AtomicInteger counter, IntList observedArgs, String sql, int... expectedSortedArgs) throws Exception {
        final StringSink expected = new StringSink();
        counter.set(0);
        synchronized (observedArgs) {
            observedArgs.clear();
        }
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try {
            printSql(sql, expected);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }

        assertBatchObservedArgs(counter, observedArgs, expected.toString(), sql, expectedSortedArgs);
    }

    private static void sortInts(IntList list) {
        for (int i = 1, n = list.size(); i < n; i++) {
            final int v = list.getQuick(i);
            int j = i - 1;
            while (j >= 0 && list.getQuick(j) > v) {
                list.setQuick(j + 1, list.getQuick(j));
                j--;
            }
            list.setQuick(j + 1, v);
        }
    }

    private void assertObservedExactLegacyParity(AtomicInteger counter, int expectedCalls, String sql) throws Exception {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        final int legacyCalls;
        final int batchCalls;
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            counter.set(0);
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(sql, expected);
            legacyCalls = counter.get();

            counter.set(0);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            printSql(sql, actual);
            batchCalls = counter.get();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }

        TestUtils.assertEquals(sql, expected, actual);
        Assert.assertEquals(sql + " (BATCH calls)", expectedCalls, batchCalls);
        Assert.assertEquals(sql + " (LEGACY calls)", legacyCalls, batchCalls);
    }

    private void assertObservedParity(AtomicInteger counter, int expectedCalls, String sql) throws Exception {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        final int batchCalls;
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            counter.set(0);
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(sql, expected);

            counter.set(0);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            printSql(sql, actual);
            batchCalls = counter.get();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }

        TestUtils.assertEquals(sql, expected, actual);
        Assert.assertEquals(sql + " (BATCH calls)", expectedCalls, batchCalls);
    }

    /**
     * Verifies that {@code wait_wal_table()} (without any {@code test_latched_counter()} wrapper) retains the full
     * {@code isObserved()} barrier across joins so it neither fans out past a {@code LIMIT} nor pushes onto a join
     * build side when the probe side is empty.
     */
    @Test(timeout = 30_000)
    public void testWalWaitFilterBarrierOnJoinLimitAndEmptyProbe() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE empty_probe (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // Leave an unapplied WAL transaction on 'waiting': any evaluation of wait_wal_table('waiting') suspends.
            execute("INSERT INTO waiting VALUES (0)");
            final TestWorkerPool pool = new TestWorkerPool("batch-wal-barrier", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)) {
                context.setQueryEngine(QueryEngine.BATCH);
                // (a) LIMIT over CROSS JOIN with driving WAL-waiting filter must stop before row 30_000 without waiting.
                final String limitSql = "SELECT a.v, b.v FROM w a CROSS JOIN u b WHERE (a.v <> 30_000 OR wait_wal_table('waiting')) LIMIT 10";
                final StringSink actual = new StringSink();
                final AtomicReference<TaskWait> waitRef = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(waitRef::set);
                try (RecordCursorFactory factory = compiler.compile(limitSql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    int rowCount = 0;
                    ResultBatch.Status status;
                    while ((status = batch.poll()) != ResultBatch.Status.END) {
                        if (status == ResultBatch.Status.PENDING) {
                            awaitNonWalWait(limitSql, waitRef);
                            continue;
                        }
                        Assert.assertEquals(ResultBatch.Status.READY, status);
                        while (batch.remaining() > 0) {
                            final Record r = batch.nextRow();
                            actual.put(r.getLong(0)).put('\t').put(r.getLong(1)).put('\n');
                            rowCount++;
                        }
                    }
                    Assert.assertEquals(10, rowCount);
                } finally {
                    TaskWait.enter(previous);
                }
                Assert.assertEquals(
                        "1\t1\n1\t2\n2\t1\n2\t2\n3\t1\n3\t2\n4\t1\n4\t2\n5\t1\n5\t2\n",
                        actual.toString()
                );

                // (b) Build-side conditional wait_wal_table() must not push down and hang when probe side is empty.
                final String[] emptyProbeQueries = {
                        "SELECT a.v, b.v FROM empty_probe a JOIN w b ON a.v = b.v WHERE (b.v <> 30_000 OR wait_wal_table('waiting'))",
                        "SELECT a.v, b.v FROM w b RIGHT JOIN empty_probe a ON b.v < a.v AND (b.v <> 30_000 OR wait_wal_table('waiting'))"
                };
                for (String emptySql : emptyProbeQueries) {
                    waitRef.set(null);
                    final TaskWait.Sink prev = TaskWait.enter(waitRef::set);
                    try (RecordCursorFactory factory = compiler.compile(emptySql, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        int rowCount = 0;
                        ResultBatch.Status status;
                        while ((status = batch.poll()) != ResultBatch.Status.END) {
                            if (status == ResultBatch.Status.PENDING) {
                                awaitNonWalWait(emptySql, waitRef);
                                continue;
                            }
                            Assert.assertEquals(ResultBatch.Status.READY, status);
                            rowCount += batch.remaining();
                            batch.skip(batch.remaining());
                        }
                        Assert.assertEquals(emptySql, 0, rowCount);
                    } finally {
                        TaskWait.enter(prev);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.halt();
                drainWalQueue();
            }
        });
    }

    private static void awaitNonWalWait(String sql, AtomicReference<TaskWait> waitRef) throws InterruptedException {
        final TaskWait wait = waitRef.getAndSet(null);
        Assert.assertFalse(sql + " unexpectedly suspended on WAL", wait instanceof TaskWalWait);
        if (wait != null) {
            final CountDownLatch ready = new CountDownLatch(1);
            wait.arm(ready::countDown);
            Assert.assertTrue(sql + " timed out waiting for non-WAL progress", ready.await(10, TimeUnit.SECONDS));
        }
    }

    private String batchExplain(String sql) throws Exception {
        final StringSink plan = new StringSink();
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            printSql("EXPLAIN " + sql, plan);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
        return plan.toString();
    }

    private static final class ObsSymFunction extends BooleanFunction implements UnaryFunction {
        private final Function arg;
        private final AtomicInteger calls;

        private ObsSymFunction(Function arg, AtomicInteger calls) {
            this.arg = arg;
            this.calls = calls;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            calls.incrementAndGet();
            return !Chars.equals(arg.getSymbol(rec), "c");
        }
    }
}
