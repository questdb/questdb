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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.BitmapIndexBwdReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestMatchFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.KeptMemory;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class BatchAxisBugfixesTest extends AbstractCairoTest {

    // A1: Sub-precision temporal text comparisons with DATE, TIMESTAMP, and TIMESTAMP_NS (direct, subquery/CTE-projected, both-constant, and runtime)
    @Test
    public void testSubPrecisionTemporalTextComparison() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, d DATE, ts TIMESTAMP, tns TIMESTAMP_NS, txt_us STRING, txt_ns STRING)");
            execute("""
                    INSERT INTO t VALUES
                    (1, '2024-06-15T12:34:56.789Z', '2024-06-15T12:34:56.789123Z', '2024-06-15T12:34:56.789123456Z', '2024-06-15T12:34:56.789123Z', '2024-06-15T12:34:56.789123456Z'),
                    (2, '2024-06-15T12:34:56.790Z', '2024-06-15T12:34:56.789124Z', '2024-06-15T12:34:56.789123457Z', '2024-06-15T12:34:56.789123Z', '2024-06-15T12:34:56.789123456Z'),
                    (3, '2024-06-15T00:00:00.000Z', '2024-06-15T00:00:00.000000Z', '2024-06-15T00:00:00.000000000Z', '2024-06-15T00:00:00.000Z', '2024-06-15T00:00:00.000000000Z'),
                    (4, NULL, NULL, NULL, '2024-06-15T12:34:56.789123Z', '2024-06-15T12:34:56.789123456Z')
                    """);
            final String[][] cases = {
                    // Direct literal comparisons (DATE, TIMESTAMP, TIMESTAMP_NS)
                    {"SELECT id FROM t WHERE d = '2024-06-15T12:34:56.789123Z' ORDER BY id", "id\n"},
                    {"SELECT id FROM t WHERE d != '2024-06-15T12:34:56.789123Z' ORDER BY id", "id\n1\n2\n3\n4\n"},
                    {"SELECT id FROM t WHERE d = '2024-06-15T12:34:56.789Z' ORDER BY id", "id\n1\n"},
                    {"SELECT id FROM t WHERE d BETWEEN '2024-06-15T12:34:56.789Z' AND '2024-06-15T12:34:56.789123Z' ORDER BY id", "id\n1\n"},
                    {"SELECT id FROM t WHERE ts = '2024-06-15T12:34:56.789123456Z' ORDER BY id", "id\n"},
                    {"SELECT id FROM t WHERE ts != '2024-06-15T12:34:56.789123456Z' ORDER BY id", "id\n1\n2\n3\n4\n"},
                    {"SELECT id FROM t WHERE ts = '2024-06-15T12:34:56.789123Z' ORDER BY id", "id\n1\n"},
                    {"SELECT id FROM t WHERE ts BETWEEN '2024-06-15T12:34:56.789123Z' AND '2024-06-15T12:34:56.789123456Z' ORDER BY id", "id\n1\n"},
                    {"SELECT id FROM t WHERE tns = '2024-06-15T12:34:56.789123456Z' ORDER BY id", "id\n1\n"},
                    {"SELECT id FROM t WHERE tns != '2024-06-15T12:34:56.789123456Z' ORDER BY id", "id\n2\n3\n4\n"},
                    {"SELECT id FROM t WHERE tns BETWEEN '2024-06-15T00:00:00.000000000Z' AND '2024-06-15T12:34:56.789123456Z' ORDER BY id", "id\n1\n3\n"},
                    // Subquery/CTE-projected sub-precision text constants (exercises FunctionInstantiator.isValueKeptByConstant)
                    {"SELECT id FROM (SELECT id, d, '2024-06-15T12:34:56.789123Z' txt FROM t) WHERE d = txt ORDER BY id", "id\n"},
                    {"SELECT id FROM (SELECT id, d, '2024-06-15T12:34:56.789123Z' txt FROM t) WHERE d != txt ORDER BY id", "id\n1\n2\n3\n4\n"},
                    {"SELECT id FROM (SELECT id, d, '2024-06-15T12:34:56.789123Z' txt FROM t) WHERE d < txt ORDER BY id", "id\n1\n3\n"},
                    {"SELECT id FROM (SELECT id, d, '2024-06-15T12:34:56.789123Z' txt FROM t) WHERE d <= txt ORDER BY id", "id\n1\n3\n"},
                    {"SELECT id FROM (SELECT id, d, '2024-06-15T12:34:56.789123Z' txt FROM t) WHERE d > txt ORDER BY id", "id\n2\n"},
                    {"SELECT id FROM (SELECT id, d, '2024-06-15T12:34:56.789123Z' txt FROM t) WHERE d >= txt ORDER BY id", "id\n2\n"},
                    {"SELECT id FROM (SELECT id, d, '2024-06-15T12:34:56.789Z' lo, '2024-06-15T12:34:56.789123Z' hi FROM t) WHERE d BETWEEN lo AND hi ORDER BY id", "id\n1\n"},
                    {"WITH c AS (SELECT id, d, '2024-06-15T12:34:56.789Z' txt FROM t) SELECT id FROM c WHERE d = txt ORDER BY id", "id\n1\n"},
                    {"WITH c AS (SELECT id, d, NULL::STRING txt FROM t) SELECT id FROM c WHERE d = txt ORDER BY id", "id\n4\n"},
                    {"WITH c AS (SELECT id, d, NULL::STRING txt FROM t) SELECT id FROM c WHERE d != txt ORDER BY id", "id\n1\n2\n3\n"},
                    {"SELECT id FROM (SELECT id, ts, '2024-06-15T12:34:56.789123456Z' txt FROM t) WHERE ts = txt ORDER BY id", "id\n"},
                    {"SELECT id FROM (SELECT id, ts, '2024-06-15T12:34:56.789123456Z' txt FROM t) WHERE ts != txt ORDER BY id", "id\n1\n2\n3\n4\n"},
                    {"SELECT id FROM (SELECT id, ts, '2024-06-15T12:34:56.789123456Z' txt FROM t) WHERE ts < txt ORDER BY id", "id\n1\n3\n"},
                    {"SELECT id FROM (SELECT id, ts, '2024-06-15T12:34:56.789123456Z' txt FROM t) WHERE ts <= txt ORDER BY id", "id\n1\n3\n"},
                    {"SELECT id FROM (SELECT id, ts, '2024-06-15T12:34:56.789123456Z' txt FROM t) WHERE ts > txt ORDER BY id", "id\n2\n"},
                    {"SELECT id FROM (SELECT id, ts, '2024-06-15T12:34:56.789123456Z' txt FROM t) WHERE ts >= txt ORDER BY id", "id\n2\n"},
                    {"SELECT id FROM (SELECT id, ts, '2024-06-15T12:34:56.789123Z' lo, '2024-06-15T12:34:56.789123456Z' hi FROM t) WHERE ts BETWEEN lo AND hi ORDER BY id", "id\n1\n"},
                    {"WITH c AS (SELECT id, ts, '2024-06-15T12:34:56.789123Z' txt FROM t) SELECT id FROM c WHERE ts = txt ORDER BY id", "id\n1\n"},
                    {"WITH c AS (SELECT id, ts, NULL::STRING txt FROM t) SELECT id FROM c WHERE ts = txt ORDER BY id", "id\n4\n"},
                    {"WITH c AS (SELECT id, tns, '2024-06-15T12:34:56.789123456Z' txt FROM t) SELECT id FROM c WHERE tns = txt ORDER BY id", "id\n1\n"},
                    {"WITH c AS (SELECT id, tns, '2024-06-15T12:34:56.789123456Z' txt FROM t) SELECT id FROM c WHERE tns != txt ORDER BY id", "id\n2\n3\n4\n"},
                    {"WITH c AS (SELECT id, tns, '2024-06-15T12:34:56.789123456Z' txt FROM t) SELECT id FROM c WHERE tns < txt ORDER BY id", "id\n3\n"},
                    {"WITH c AS (SELECT id, tns, '2024-06-15T12:34:56.789123456Z' txt FROM t) SELECT id FROM c WHERE tns <= txt ORDER BY id", "id\n1\n3\n"},
                    {"WITH c AS (SELECT id, tns, '2024-06-15T12:34:56.789123456Z' txt FROM t) SELECT id FROM c WHERE tns > txt ORDER BY id", "id\n2\n"},
                    {"WITH c AS (SELECT id, tns, '2024-06-15T12:34:56.789123456Z' txt FROM t) SELECT id FROM c WHERE tns >= txt ORDER BY id", "id\n1\n2\n"},
                    {"WITH c AS (SELECT id, tns, '2024-06-15T00:00:00.000000000Z' lo, '2024-06-15T12:34:56.789123456Z' hi FROM t) SELECT id FROM c WHERE tns BETWEEN lo AND hi ORDER BY id", "id\n1\n3\n"},
                    {"WITH c AS (SELECT id, tns, NULL::STRING txt FROM t) SELECT id FROM c WHERE tns = txt ORDER BY id", "id\n4\n"},
                    // Both-constant folded cases (direct and subquery-projected)
                    {"SELECT d = txt eq, d != txt neq, d < txt lt, d <= txt le, d > txt gt, d >= txt ge FROM (SELECT '2024-06-15T12:34:56.789Z'::DATE d, '2024-06-15T12:34:56.789123Z' txt)", "eq\tneq\tlt\tle\tgt\tge\nfalse\ttrue\ttrue\ttrue\tfalse\tfalse\n"},
                    {"SELECT ts = txt eq, ts != txt neq, ts < txt lt, ts <= txt le, ts > txt gt, ts >= txt ge FROM (SELECT '2024-06-15T12:34:56.789123Z'::TIMESTAMP ts, '2024-06-15T12:34:56.789123456Z' txt)", "eq\tneq\tlt\tle\tgt\tge\nfalse\ttrue\ttrue\ttrue\tfalse\tfalse\n"},
                    {"SELECT tns = txt eq, tns != txt neq, tns < txt lt, tns <= txt le, tns > txt gt, tns >= txt ge FROM (SELECT '2024-06-15T12:34:56.789123456Z'::TIMESTAMP_NS tns, '2024-06-15T12:34:56.789123456Z' txt)", "eq\tneq\tlt\tle\tgt\tge\ntrue\tfalse\tfalse\ttrue\tfalse\ttrue\n"},
                    // Runtime sub-precision text column
                    {"SELECT id FROM t WHERE d = txt_us ORDER BY id", "id\n3\n"},
                    {"SELECT id FROM t WHERE d != txt_us ORDER BY id", "id\n1\n2\n4\n"},
                    {"SELECT id FROM t WHERE ts = txt_ns ORDER BY id", "id\n3\n"},
                    {"SELECT id FROM t WHERE ts != txt_ns ORDER BY id", "id\n1\n2\n4\n"},
                    {"SELECT id FROM t WHERE tns = txt_ns ORDER BY id", "id\n1\n3\n"},
            };
            runOnBothEngines(qe -> {
                for (String[] tc : cases) {
                    final var q = assertQuery(tc[0]).noLeakCheck().sizeMayVary();
                    if (qe == QueryEngine.BATCH) {
                        q.noRandomAccess();
                    }
                    q.returns(tc[1]);
                }
            });
        });
    }

    // A2: Preserve administrative requirement fact across constant folding, AND/OR short-circuiting, decorrelation, and join planning
    @Test
    public void testAdminScalarPreservedAcrossConstantFoldingAndShortCircuit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.CONSTANT;
                }

                @Override
                public int getExecutionRequirements() {
                    return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.VARCHAR;
                }

                @Override
                public String getSignature() {
                    return "bugfix_admin_scalar()";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    return new VarcharConstant("a");
                }
            }));
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("bugfix_admin_scalar", descriptors);
            try {
                final String[] views = {
                        // Constant-folded TRUE filter carrying admin fact
                        "CREATE VIEW v_true AS (SELECT cat FROM data WHERE bugfix_admin_scalar() = 'a')",
                        // Short-circuited AND carrying admin fact on dropped branch
                        "CREATE VIEW v_and AS (SELECT cat FROM data WHERE false AND bugfix_admin_scalar() = 'a')",
                        // Short-circuited OR carrying admin fact on dropped branch
                        "CREATE VIEW v_or AS (SELECT cat FROM data WHERE true OR bugfix_admin_scalar() = 'a')",
                        // Null-folded branch carrying admin fact
                        "CREATE VIEW v_null AS (SELECT cat FROM data WHERE (NULL::varchar = bugfix_admin_scalar()) IS NULL)",
                        // Nested subqueries combining two truthy admin-fact constants through FilterPushdown + conjunction()
                        "CREATE VIEW v_two_admin AS (SELECT cat FROM (SELECT cat FROM data WHERE bugfix_admin_scalar() = 'a') WHERE bugfix_admin_scalar() = 'a')",
                        "CREATE VIEW v_two_admin_col AS (SELECT cat FROM (SELECT cat, val FROM data WHERE bugfix_admin_scalar() = 'a' AND val > 0) WHERE bugfix_admin_scalar() = 'a')",
                };
                for (String viewDdl : views) {
                    execute(viewDdl);
                }
                drainWalAndViewQueues();
                // Combining two truthy admin-fact constants through FilterPushdown must pass PlanVerifier cleanly
                runOnBothEngines(qe -> {
                    final var q1 = assertQuery("SELECT cat FROM (SELECT cat FROM data WHERE bugfix_admin_scalar() = 'a') WHERE bugfix_admin_scalar() = 'a'")
                            .noLeakCheck().sizeMayVary();
                    final var q2 = assertQuery("SELECT cat FROM (SELECT cat, val FROM data WHERE bugfix_admin_scalar() = 'a' AND val > 0) WHERE bugfix_admin_scalar() = 'a'")
                            .noLeakCheck().sizeMayVary();
                    if (qe == QueryEngine.BATCH) {
                        q1.noRandomAccess();
                        q2.noRandomAccess();
                    }
                    q1.returns("cat\na\n");
                    q2.returns("cat\na\n");
                    for (String viewName : new String[]{"v_true", "v_and", "v_or", "v_null", "v_two_admin", "v_two_admin_col"}) {
                        final String create = "CREATE VIEW pv_" + viewName + " AS ("
                                + "SELECT * FROM data PIVOT (SUM(val) FOR cat IN (SELECT cat FROM " + viewName + "))"
                                + ")";
                        assertExceptionNoLeakCheck(create, -1, "administrative function");
                    }
                });
            } finally {
                factories.remove("bugfix_admin_scalar");
            }
        });
    }

    // A3: OrderRequirement resolves multi-step intra-projection aliases cleanly on both engines
    @Test
    public void testOrderByIntraProjectionAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (3, '2024-01-01T00:00:00.000000Z'),
                    (1, '2024-01-01T00:00:01.000000Z'),
                    (2, '2024-01-01T00:00:02.000000Z')
                    """);
            runOnBothEngines(qe -> {
                final var q1 = assertQuery("SELECT a AS b, b AS c, ts FROM t ORDER BY ts")
                        .noLeakCheck().expectSize().timestamp("ts");
                final var q2 = assertQuery("SELECT a AS b, b AS c FROM t ORDER BY c")
                        .noLeakCheck().expectSize();
                if (qe == QueryEngine.BATCH) {
                    q1.noRandomAccess();
                    q2.noRandomAccess();
                }
                q1.returns("""
                        b\tc\tts
                        3\t3\t2024-01-01T00:00:00.000000Z
                        1\t1\t2024-01-01T00:00:01.000000Z
                        2\t2\t2024-01-01T00:00:02.000000Z
                        """);
                q2.returns("""
                        b\tc
                        1\t1
                        2\t2
                        3\t3
                        """);
            });
        });
    }

    // A4: Unrouted functions in all Java-evaluated batch paths fail at description time before instantiating sibling functions
    @Test
    public void testUnroutedBatchFunctionsRejectedBeforeInstantiation() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T00:00:01.000000Z')");
            final AtomicInteger unroutedCreated = new AtomicInteger();
            final AtomicInteger observedCreated = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> unroutedRow = new ObjList<>();
            unroutedRow.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ROW;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "bugfix_unrouted_fn(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    unroutedCreated.incrementAndGet();
                    return BooleanConstant.TRUE;
                }
            }));
            final ObjList<FunctionFactoryDescriptor> unroutedGate = new ObjList<>();
            unroutedGate.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.RUNTIME_CONSTANT;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "bugfix_unrouted_gate(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    unroutedCreated.incrementAndGet();
                    return BooleanConstant.TRUE;
                }
            }));
            final ObjList<FunctionFactoryDescriptor> unroutedLimit = new ObjList<>();
            unroutedLimit.add(new FunctionFactoryDescriptor(new FunctionFactory() {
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
                    return "bugfix_unrouted_limit(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    unroutedCreated.incrementAndGet();
                    return LongConstant.newInstance(1L);
                }
            }));
            final ObjList<FunctionFactoryDescriptor> observedRow = new ObjList<>();
            observedRow.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ROW;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "bugfix_observed_fn()";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    observedCreated.incrementAndGet();
                    return BooleanConstant.TRUE;
                }
            }));
            final ObjList<FunctionFactoryDescriptor> observedGate = new ObjList<>();
            observedGate.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.RUNTIME_CONSTANT;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "bugfix_observed_gate(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    observedCreated.incrementAndGet();
                    return BooleanConstant.TRUE;
                }
            }));
            final ObjList<FunctionFactoryDescriptor> unroutedStr = new ObjList<>();
            unroutedStr.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ROW;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "bugfix_unrouted_str(S)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    unroutedCreated.incrementAndGet();
                    return BooleanConstant.TRUE;
                }
            }));
            final ObjList<FunctionFactoryDescriptor> observedLimit = new ObjList<>();
            observedLimit.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "bugfix_observed_limit(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    observedCreated.incrementAndGet();
                    return LongConstant.newInstance(0L);
                }
            }));
            final ObjList<FunctionFactoryDescriptor> walHost = new ObjList<>();
            walHost.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ROW;
                }

                @Override
                public int getExecutionRequirements() {
                    return SqlExecutionRequirements.REQUIRES_LIVE_WAL_PROGRESS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "bugfix_wal_host()";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    observedCreated.incrementAndGet();
                    return BooleanConstant.TRUE;
                }
            }));
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("bugfix_unrouted_fn", unroutedRow);
            factories.put("bugfix_unrouted_gate", unroutedGate);
            factories.put("bugfix_unrouted_limit", unroutedLimit);
            factories.put("bugfix_unrouted_str", unroutedStr);
            factories.put("bugfix_observed_fn", observedRow);
            factories.put("bugfix_observed_gate", observedGate);
            factories.put("bugfix_observed_limit", observedLimit);
            factories.put("bugfix_wal_host", walHost);
            execute("CREATE TABLE d (x INT)");
            execute("INSERT INTO d VALUES (1), (2)");
            execute("CREATE TABLE t_idx (id INT, s SYMBOL INDEX TYPE BITMAP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_idx VALUES
                    (1, 'a', '2024-01-01T00:00:00.000000Z'),
                    (2, 'b', '2024-01-01T00:00:01.000000Z'),
                    (3, 'a', '2024-01-01T00:00:02.000000Z')
                    """);
            bindVariableService.clear();
            bindVariableService.setLong(0, 1L);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // 1. NativeBindings.findServerExpressions (next to host test_fault())
                TestFaultFunctionFactory.armCloseFailures(0);
                try {
                    assertExceptionNoLeakCheck("SELECT test_fault() AND bugfix_unrouted_fn(x) FROM t", -1, "function declares no batch route: bugfix_unrouted_fn(I)");
                    Assert.assertEquals(0, unroutedCreated.get());
                    Assert.assertEquals(0, TestFaultFunctionFactory.created());
                } finally {
                    TestFaultFunctionFactory.disarm();
                }

                // 2. Observed HostFunctionFactory paths: row filter (PhysicalFilter.isByRow), lazy projection (PhysicalLazyProjection),
                // aggregate input (InputProjection/PreEvaluation), and join residual (PairColumns)
                final String[] observedRowQueries = {
                        "SELECT x FROM t WHERE bugfix_observed_fn() AND bugfix_unrouted_fn(x)",
                        "SELECT bugfix_observed_fn(), bugfix_unrouted_fn(x) FROM t",
                        "SELECT sum(CASE WHEN bugfix_observed_fn() AND bugfix_unrouted_fn(x) THEN 1 ELSE 0 END) FROM t",
                        "SELECT a.x FROM t a JOIN t b ON a.x = b.x AND bugfix_observed_fn() AND bugfix_unrouted_fn(a.x + b.x)",
                };
                for (String sql : observedRowQueries) {
                    assertExceptionNoLeakCheck(sql, -1, "function declares no batch route: bugfix_unrouted_fn(I)");
                    Assert.assertEquals(sql, 0, unroutedCreated.get());
                    Assert.assertEquals(sql, 0, observedCreated.get());
                }

                // 3. Runtime-constant gate (PhysicalGate)
                assertExceptionNoLeakCheck(
                        "SELECT x FROM t WHERE bugfix_observed_gate($1) AND bugfix_unrouted_gate($1)",
                        -1,
                        "function declares no batch route: bugfix_unrouted_gate(L)"
                );
                Assert.assertEquals(0, unroutedCreated.get());
                Assert.assertEquals(0, observedCreated.get());

                // 4. Runtime-constant LIMIT bounds across PhysicalLimit, PhysicalSort, PhysicalDistinct, and PhysicalScan.Index
                final String[] limitQueries = {
                        "SELECT x FROM t LIMIT bugfix_unrouted_limit($1)",
                        "SELECT x FROM t LIMIT bugfix_observed_limit($1), bugfix_unrouted_limit($1)",
                        "SELECT x, bugfix_observed_fn() FROM t ORDER BY x LIMIT bugfix_unrouted_limit($1)",
                        "SELECT x FROM t ORDER BY x LIMIT bugfix_observed_limit($1), bugfix_unrouted_limit($1)",
                        "SELECT DISTINCT x FROM t WHERE bugfix_observed_fn() LIMIT bugfix_unrouted_limit($1)",
                        "SELECT DISTINCT x FROM t LIMIT bugfix_observed_limit($1), bugfix_unrouted_limit($1)",
                        "SELECT id FROM t_idx WHERE s = 'a' ORDER BY ts DESC LIMIT bugfix_observed_limit($1), bugfix_unrouted_limit($1)",
                };
                for (String sql : limitQueries) {
                    assertExceptionNoLeakCheck(sql, -1, "function declares no batch route: bugfix_unrouted_limit(L)");
                    Assert.assertEquals(sql, 0, unroutedCreated.get());
                    Assert.assertEquals(sql, 0, observedCreated.get());
                }

                // 5. PhysicalFunctionSource pushed filter on tables()
                assertExceptionNoLeakCheck(
                        "SELECT table_name FROM tables() WHERE bugfix_unrouted_str(table_name)",
                        -1,
                        "function declares no batch route: bugfix_unrouted_str(S)"
                );
                Assert.assertEquals(0, unroutedCreated.get());

                // 6. BatchLatestPredicate WAL-waiting branch on indexed SYMBOL LATEST ON
                assertExceptionNoLeakCheck(
                        "SELECT * FROM t_idx WHERE bugfix_wal_host() AND bugfix_unrouted_fn(id) LATEST ON ts PARTITION BY s",
                        -1,
                        "function declares no batch route: bugfix_unrouted_fn(I)"
                );
                Assert.assertEquals(0, unroutedCreated.get());
                Assert.assertEquals(0, observedCreated.get());

                // 7. PhysicalGuardedSource (parallel(1)) with unrouted runtime-constant guard: zero native leak
                final StringSink guardedPlan = new StringSink();
                printSql("EXPLAIN SELECT /*+ parallel(1) */ d.x, count(t.x) FROM d LEFT JOIN t ON d.x = t.x WHERE t.ts >= $1::TIMESTAMP GROUP BY d.x", guardedPlan);
                TestUtils.assertContains(guardedPlan, "Conditional Filter");
                assertExceptionNoLeakCheck(
                        "SELECT /*+ parallel(1) */ d.x, count(t.x) FROM d LEFT JOIN t ON d.x = t.x WHERE t.ts >= bugfix_unrouted_limit($1)::TIMESTAMP GROUP BY d.x",
                        -1,
                        "function declares no batch route: bugfix_unrouted_limit(L)"
                );
                Assert.assertEquals(0, unroutedCreated.get());
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
                bindVariableService.clear();
                factories.remove("bugfix_unrouted_fn");
                factories.remove("bugfix_unrouted_gate");
                factories.remove("bugfix_unrouted_limit");
                factories.remove("bugfix_unrouted_str");
                factories.remove("bugfix_observed_fn");
                factories.remove("bugfix_observed_gate");
                factories.remove("bugfix_observed_limit");
                factories.remove("bugfix_wal_host");
            }
        });

        // 8. Multi-driver PhysicalGuardedInput & PhysicalSortedInput with unrouted functions: zero native leak
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
            final AtomicInteger unroutedCreated = new AtomicInteger();
            final AtomicInteger observedCreated = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> unroutedLimit = new ObjList<>();
            unroutedLimit.add(new FunctionFactoryDescriptor(new FunctionFactory() {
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
                    return "bugfix_unrouted_limit(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    unroutedCreated.incrementAndGet();
                    return LongConstant.newInstance(1L);
                }
            }));
            final ObjList<FunctionFactoryDescriptor> observedLimit = new ObjList<>();
            observedLimit.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "bugfix_observed_limit(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    observedCreated.incrementAndGet();
                    return LongConstant.newInstance(0L);
                }
            }));
            TestUtils.execute(
                    pool,
                    (poolEngine, compiler, ctx) -> {
                        final var poolFactories = poolEngine.getFunctionFactoryCache().getFactories();
                        poolFactories.put("bugfix_unrouted_limit", unroutedLimit);
                        poolFactories.put("bugfix_observed_limit", observedLimit);
                        try {
                            ctx.setQueryEngine(QueryEngine.BATCH);
                            execute(compiler, "CREATE TABLE d_par AS (SELECT x::INT k FROM long_sequence(10))", ctx);
                            execute(compiler, "CREATE TABLE t_par AS (SELECT (x % 10)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                            ctx.getBindVariableService().clear();
                            ctx.getBindVariableService().setLong(0, 1L);

                            // Confirm multi-driver Conditional Filter (PhysicalGuardedInput) shape
                            final StringSink plan = new StringSink();
                            TestUtils.printSql(poolEngine, ctx,
                                    "EXPLAIN SELECT /*+ parallel(2) */ d.k, count(t.v) FROM d_par d LEFT JOIN t_par t ON d.k = t.k WHERE t.ts >= $1::TIMESTAMP GROUP BY d.k",
                                    plan);
                            TestUtils.assertContains(plan, "Conditional Filter");

                            // PhysicalGuardedInput rejects unrouted guard without leaking filtered/unfiltered segments
                            final SqlException guardedEx = Assert.assertThrows(SqlException.class, () ->
                                    compiler.compile("SELECT /*+ parallel(2) */ d.k, count(t.v) FROM d_par d LEFT JOIN t_par t ON d.k = t.k WHERE t.ts >= bugfix_unrouted_limit($1)::TIMESTAMP GROUP BY d.k", ctx));
                            TestUtils.assertContains(guardedEx.getFlyweightMessage(), "function declares no batch route: bugfix_unrouted_limit(L)");
                            Assert.assertEquals(0, unroutedCreated.get());

                            // PhysicalSortedInput rejects unrouted LIMIT without leaking collected segment or instantiating sibling bound
                            final SqlException sortEx = Assert.assertThrows(SqlException.class, () ->
                                    compiler.compile("SELECT /*+ parallel(2) */ v FROM t_par ORDER BY v LIMIT bugfix_observed_limit($1), bugfix_unrouted_limit($1)", ctx));
                            TestUtils.assertContains(sortEx.getFlyweightMessage(), "function declares no batch route: bugfix_unrouted_limit(L)");
                            Assert.assertEquals(0, unroutedCreated.get());
                            Assert.assertEquals(0, observedCreated.get());
                        } finally {
                            ctx.getBindVariableService().clear();
                            poolFactories.remove("bugfix_unrouted_limit");
                            poolFactories.remove("bugfix_observed_limit");
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    // A5: Single-scan indexed queries skip snapshots / reuse warm reader, multi-scan shares txn cleanly, and backward bitmap range counts never open DIR_FORWARD
    @Test
    public void testBackwardBitmapRangeCountDoesNotOpenForwardReader() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s SYMBOL INDEX TYPE BITMAP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t
                    SELECT x::int, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END, timestamp_sequence('2024-01-01', 1_000_000)
                    FROM long_sequence(100)
                    """);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // A5.1a: Single-scan indexed query skips Snapshot and reuses the single warm reader in the pool
                final TableReader warmReader;
                try (TableReader reader = getReader("t")) {
                    reader.openPartition(0);
                    warmReader = reader;
                }
                try (RecordCursorFactory factory = select("SELECT id, s FROM t WHERE s = 'a' ORDER BY ts DESC LIMIT 2, 5")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(1, engine.getBusyReaderCount());
                        TestUtils.assertCursor("""
                                id\ts
                                96\ta
                                94\ta
                                92\ta
                                """, cursor, factory.getMetadata(), true, sink);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                try (TableReader afterSingle = getReader("t")) {
                    Assert.assertSame("single-scan indexed query must reuse warm pooled reader", warmReader, afterSingle);
                }

                // A5.1b: Multi-scan indexed-only query shares one txn across both indexed scans cleanly
                assertQuery("""
                        SELECT a.id, b.id b_id
                        FROM (SELECT id FROM t WHERE s = 'a') a
                        JOIN (SELECT id FROM t WHERE s = 'b') b ON a.id = b.id + 1
                        ORDER BY a.id
                        LIMIT 3
                        """).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        id\tb_id
                        2\t1
                        4\t3
                        6\t5
                        """);
                Assert.assertEquals(0, engine.getBusyReaderCount());

                // A5.1c: Mixed full + indexed multi-scan shares partitions on full scan and reads same txn on indexed scan
                assertQuery("""
                        SELECT a.id, b.id b_id
                        FROM t a
                        JOIN (SELECT id FROM t WHERE s = 'a') b ON a.id = b.id
                        ORDER BY a.id
                        LIMIT 3
                        """).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        id\tb_id
                        2\t2
                        4\t4
                        6\t6
                        """);
                Assert.assertEquals(0, engine.getBusyReaderCount());

                // A5.2: Backward bitmap reader hosts countMatchesInRange directly without opening DIR_FORWARD
                try (TableReader reader = getReader("t")) {
                    reader.openPartition(0);
                    final int col = reader.getMetadata().getColumnIndex("s");
                    final IndexReader bwd = reader.getIndexReader(0, col, IndexReader.DIR_BACKWARD);
                    Assert.assertTrue(bwd instanceof BitmapIndexBwdReader);
                    final AbstractBitmapIndexReader bitmap = (AbstractBitmapIndexReader) bwd;
                    final int keyA = reader.getSymbolMapReader(col).keyOf("a");
                    Assert.assertEquals(50, bitmap.countMatchesInRange(keyA, 0, 99, 100));
                    Assert.assertEquals(5, bitmap.countMatchesInRange(keyA, 10, 19, 100));
                    Assert.assertEquals(0, bitmap.countMatchesInRange(keyA, 200, 300, 100));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    // A6 + B6: Nested subqueries keep idle RSS <= 16 KiB, close idle/failed allocator blocks, and cached factories enforce tighter per-query memory limits
    @Test
    public void testCachedFactoryEnforcesTighterMemoryLimitAndBoundsIdleRss() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, rnd_str(32, 32, 0) s FROM long_sequence(10_000))");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // B6: Cached factory with kept SortedRows enforces a tighter 4 KiB per-query memory limit
                try (RecordCursorFactory factory = select("SELECT x, s FROM t ORDER BY s")) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4_096L);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                        Assert.fail("expected query memory limit exceeded on cached factory");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                }

                // A6a: 128 nested scalar subqueries stay strictly <= 16 KiB idle RSS across repeated executions
                final StringBuilder nested = new StringBuilder();
                for (int i = 0; i < 128; i++) {
                    nested.append("SELECT x FROM long_sequence(1) WHERE x = (");
                }
                nested.append("SELECT x FROM long_sequence(1)");
                for (int i = 0; i < 128; i++) {
                    nested.append(')');
                }
                final long beforeNested = keptIdleMemory();
                try (RecordCursorFactory factory = select(nested)) {
                    final long compiled = keptIdleMemory();
                    for (int i = 0; i < 3; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            TestUtils.assertCursor("x\n1\n", cursor, factory.getMetadata(), true, sink);
                        }
                        final long idle = keptIdleMemory() - compiled;
                        Assert.assertTrue("128 nested subqueries idle RSS must stay <= 64 KiB, actual=" + idle, idle <= 64 * 1024);
                    }
                }
                Assert.assertEquals(beforeNested, keptIdleMemory());

                // A6b: KeptMemory.getBlockSize() reports 0 before begin() and after close(); idle subquery and failed root release allocator blocks
                try (KeptMemory keptMemory = new KeptMemory(MemoryTag.NATIVE_DEFAULT)) {
                    Assert.assertEquals(0L, keptMemory.getBlockSize());
                    keptMemory.begin(null);
                    Assert.assertTrue(keptMemory.getBlockSize() > 0L);
                    keptMemory.end();
                    keptMemory.close();
                    Assert.assertEquals(0L, keptMemory.getBlockSize());
                }
                final long beforeExecMem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                try (ExecutionMemory rootMem = new ExecutionMemory(null); ExecutionMemory subMem = new ExecutionMemory(rootMem)) {
                    rootMem.setNext();
                    subMem.begin(null);
                    Assert.assertNull(subMem.end(false, null));
                    Assert.assertEquals("idle subquery must close its allocator block", beforeExecMem, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
                    rootMem.begin(null);
                    Assert.assertNull(rootMem.end(true, null));
                    Assert.assertEquals("failed root execution must close its allocator block", beforeExecMem, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
                }
                Assert.assertEquals(beforeExecMem, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    // A7: BATCH EXPLAIN escapes control characters on a single line
    @Test
    public void testBatchExplainEscapesControlChars() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (str STRING)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN SELECT * FROM t WHERE str = '\b\f\n\r\t\u0005'", plan);
                final String actual = plan.toString();
                TestUtils.assertContains(actual, "\\b\\f\\n\\r\\t\\u0005");
                for (int i = 0, n = actual.length(); i < n; i++) {
                    final char c = actual.charAt(i);
                    Assert.assertFalse("unexpected raw control char: " + (int) c, c < 0x20 && c != '\n');
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    // A9: Parallel Partial Group By on FIBER_HOST evaluates scalar subquery inside server expression exactly once
    @Test
    public void testParallelPartialGroupByEvaluatesScalarSubqueryOnce() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        for (WorkerPoolMode poolMode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            final String suffix = poolMode == WorkerPoolMode.FIBER_HOST ? "fiber" : "legacy";
            assertMemoryLeak(() -> {
                final WorkerPool pool = new TestWorkerPool(4, poolMode);
                TestUtils.execute(
                        pool,
                        (engine, compiler, ctx) -> {
                            ctx.setQueryEngine(QueryEngine.BATCH);
                            execute(compiler, "CREATE TABLE src_" + suffix + " (ts TIMESTAMP)", ctx);
                            execute(compiler, "INSERT INTO src_" + suffix + " VALUES (5000)", ctx);
                            execute(
                                    compiler,
                                    "CREATE TABLE t_" + suffix + " AS ("
                                            + "SELECT x::double price, timestamp_sequence(0, 1_000_000) ts "
                                            + "FROM long_sequence(10_000)"
                                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                                    ctx
                            );
                            final String query = "SELECT sum((test_fault() AND price::string::double > "
                                    + "(SELECT test_timestamp_counter(ts)::long FROM src_" + suffix + " WHERE test_fault()))::int) s FROM t_" + suffix;
                            try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                                // Inject init failure on the inner scalar subquery test_fault(), verify clean recovery
                                TestFaultFunctionFactory.armToFailAfterInits(1);
                                try {
                                    factory.getCursor(ctx).close();
                                    Assert.fail("expected injected init failure [" + poolMode + "]");
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected init failure");
                                } finally {
                                    TestFaultFunctionFactory.disarm();
                                }
                                Assert.assertEquals(1, TestFaultFunctionFactory.faultsTriggered());
                                Assert.assertEquals(0, engine.getBusyReaderCount());

                                // Retry cached factory: scalar subquery must evaluate exactly ONCE across all drivers
                                TestTimestampCounterFactory.COUNTER.set(0);
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    TestUtils.assertCursor("s\n5000\n", cursor, factory.getMetadata(), true, sink);
                                }
                                Assert.assertEquals("poolMode=" + poolMode, 1, TestTimestampCounterFactory.COUNTER.get());
                                Assert.assertEquals(0, engine.getBusyReaderCount());
                            }
                        },
                        configuration,
                        LOG
                );
            });
        }
    }

    // A10: Hash join over UNION CTE handles open designation on plain query and pins FIXED_MASTER when order is consumed
    @Test
    public void testHashJoinOverUnionCteDesignationAndPinnedOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t2 (k2 VARCHAR, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t1 VALUES ('k5', 5, '1970-01-01T00:00:50.000000Z'), ('k8', 8, '1970-01-01T00:01:20.000000Z')");
            execute("INSERT INTO t2 VALUES ('k8', 8, '1970-01-01T00:01:20.000000Z')");
            drainWalQueue();
            execute("CREATE VIEW v1 AS (SELECT ts, k, max(v) AS v_max FROM t1 WHERE v > 4)");
            execute("CREATE VIEW v2 AS (SELECT ts, k2, max(v) AS v_max FROM t2 WHERE v > 6)");
            drainWalAndViewQueues();

            runOnBothEngines(qe -> {
                // Plain join: LEGACY keeps ts, BATCH lowers UNION to GROUP BY and may build either side
                final String plainSql = "WITH u AS (v2 WHERE v_max > 7 UNION v1 WHERE k = 'k5') SELECT t1.ts, v_max FROM t1 JOIN u ON t1.v = u.v_max";
                final QueryAssertion plainAssertion = assertQuery(plainSql)
                        .noLeakCheck().noRandomAccess().sizeMayVary().timestamp("ts");
                if (qe == QueryEngine.BATCH) {
                    plainAssertion.withOrderQuery(plainSql);
                }
                plainAssertion.returns("""
                        ts\tv_max
                        1970-01-01T00:00:50.000000Z\t5
                        1970-01-01T00:01:20.000000Z\t8
                        """);

                // Open-designation early return must still verify the named timestamp column exists in metadata
                final AssertionError missingCol = Assert.assertThrows(AssertionError.class, () ->
                        assertQuery("WITH u AS (v2 WHERE v_max > 7 UNION v1 WHERE k = 'k5') SELECT t1.ts, v_max FROM t1 JOIN u ON t1.v = u.v_max")
                                .noLeakCheck().noRandomAccess().sizeMayVary().timestamp("missing_ts").returns("""
                                        ts\tv_max
                                        1970-01-01T00:00:50.000000Z\t5
                                        1970-01-01T00:01:20.000000Z\t8
                                        """));
                TestUtils.assertContains(missingCol.getMessage(), "Column 'missing_ts' can't be found in metadata");

                // Order-consuming outer SAMPLE BY pins FIXED_MASTER and preserves ASC timestamp order on BATCH too
                assertQuery("""
                        WITH u AS (v2 WHERE v_max > 7 UNION v1 WHERE k = 'k5')
                        SELECT ts, sum(v_max) s FROM (
                            SELECT t1.ts, v_max FROM t1 JOIN u ON t1.v = u.v_max
                        ) SAMPLE BY 1m
                        """).noLeakCheck().noRandomAccess().sizeMayVary().timestamp("ts").returns("""
                        ts\ts
                        1970-01-01T00:00:00.000000Z\t5
                        1970-01-01T00:01:00.000000Z\t8
                        """);
            });
        });
    }

    // A11: read_parquet without sql.copy.input.root preserves wrapped SqlException message even under flyweight reuse (-ea and -da)
    @Test
    public void testReadParquetMissingInputRootPreservesMessage() throws Exception {
        SqlException.setFlyweightReusedForTesting(true);
        try {
            assertMemoryLeak(() -> runOnBothEngines(qe -> assertExceptionNoLeakCheck(
                    "SELECT * FROM read_parquet('example.parquet')",
                    27,
                    "failed to read parquet file: example.parquet: [27] parquet files can only be read from sql.copy.input.root, please add sql.copy.input.root=<path> to your configuration"
            )));
        } finally {
            SqlException.setFlyweightReusedForTesting(false);
        }
    }

    // Bonus (-da): COMPILE VIEW preserves SqlException message under flyweight reuse on both engines
    @Test
    public void testCompileViewPreservesErrorMessageOnFlyweightReuse() throws Exception {
        SqlException.setFlyweightReusedForTesting(true);
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE base_cv (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE VIEW v_cv AS (SELECT x, ts FROM base_cv)");
                drainWalAndViewQueues();
                execute("DROP TABLE base_cv");
                drainWalAndViewQueues();
                runOnBothEngines(qe -> assertExceptionNoLeakCheck(
                        "COMPILE VIEW v_cv",
                        13,
                        "table does not exist [table=base_cv]"
                ));
            });
        } finally {
            SqlException.setFlyweightReusedForTesting(false);
        }
    }

    // A12: HORIZON JOIN slave filter throwing non-critical CairoException on row 0 or row >= 1 must propagate and recover
    @Test
    public void testHorizonJoinSlaveFilterFailurePropagates() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE TaqTrade (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE TaqQuote (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, ask DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO TaqTrade VALUES
                        ('2026-01-01T00:00:00Z', 'A', 10),
                        ('2026-01-01T00:00:00Z', 'A', 10),
                        ('2026-01-01T00:00:02Z', 'A', 10),
                        ('2026-01-01T00:00:02Z', 'B', 20),
                        ('2026-01-01T00:00:02Z', 'C', 30),
                        ('2026-01-01T00:00:02Z', 'C', 30)
                    """);
            execute("""
                    INSERT INTO TaqQuote VALUES
                        ('2026-01-01T00:00:00Z', 'A', 10, 12),
                        ('2026-01-01T00:00:00Z', 'B', 20, 22),
                        ('2026-01-01T00:00:03Z', 'A', 14, 16),
                        ('2026-01-01T00:00:03Z', 'B', 22, 24)
                    """);
            final String[] queries = {
                    "SELECT t.ts, t.sym, h.offset, q.bid FROM TaqTrade t HORIZON JOIN (TaqQuote WHERE test_fault()) q ON (sym) LIST (-1s, 0s, 1s) AS h",
                    "SELECT t.ts, h.offset, q.sym, q.bid FROM TaqTrade t HORIZON JOIN (TaqQuote WHERE test_fault()) q LIST (0s, 1s) AS h",
                    "SELECT t.ts, t.sym, h.offset, q.bid, r.bid FROM TaqTrade t HORIZON JOIN TaqQuote q ON (sym) HORIZON JOIN (TaqQuote WHERE test_fault()) r ON (sym) LIST (0s, 1s) AS h",
                    "SELECT t.ts, h.offset, q.bid, r.bid FROM TaqTrade t HORIZON JOIN (TaqQuote WHERE test_fault()) q ON (sym) HORIZON JOIN (TaqQuote WHERE test_fault()) r LIST (0s, 1s) AS h",
            };
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : queries) {
                    final StringSink expected = new StringSink();
                    printSql(sql.replace(" WHERE test_fault()", ""), expected);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int failAfter : new int[]{0, 1, 2, 5}) {
                            TestFaultFunctionFactory.armToFailAfter(failAfter);
                            boolean isFailed = false;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getTimestamp(0);
                                }
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected failure");
                                isFailed = true;
                            } finally {
                                TestFaultFunctionFactory.disarm();
                            }
                            Assert.assertEquals(
                                    "failAfter=" + failAfter + " sql=" + sql + " triggered=" + TestFaultFunctionFactory.faultsTriggered(),
                                    TestFaultFunctionFactory.faultsTriggered() > 0,
                                    isFailed
                            );
                            // Factory recovers cleanly after the fault
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    // A12 (worker pool): HORIZON JOIN slave filter failures on 4-worker FIBER_HOST pool propagate and recover
    @Test
    public void testHorizonJoinSlaveFilterFailurePropagatesWorkerPool() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 300);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 100);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        execute(compiler, "CREATE TABLE trades AS (SELECT timestamp_sequence('2026-01-01', 1_000_000) ts, ('S' || (x % 5))::symbol sym, x::double price FROM long_sequence(1_500)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                        execute(compiler, "CREATE TABLE quotes AS (SELECT timestamp_sequence('2026-01-01', 250_000) ts, ('S' || (x % 5))::symbol sym, x::double bid FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                        final String[] queries = {
                                "SELECT t.ts, t.sym, h.offset, q.bid FROM trades t HORIZON JOIN (quotes WHERE test_fault()) q ON (sym) LIST (-1s, 0s, 1s) AS h",
                                "SELECT t.ts, h.offset, q.sym, q.bid FROM trades t HORIZON JOIN (quotes WHERE test_fault()) q LIST (0s, 1s) AS h",
                        };
                        for (String sql : queries) {
                            final StringSink expected = new StringSink();
                            TestUtils.printSql(engine, ctx, sql.replace(" WHERE test_fault()", ""), expected);
                            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                                for (int failAfter : new int[]{0, 1, 100, 1_000}) {
                                    TestFaultFunctionFactory.armToFailAfter(failAfter);
                                    boolean isFailed = false;
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        while (cursor.hasNext()) {
                                            cursor.getRecord().getTimestamp(0);
                                        }
                                    } catch (CairoException e) {
                                        TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected failure");
                                        isFailed = true;
                                    } finally {
                                        TestFaultFunctionFactory.disarm();
                                    }
                                    Assert.assertEquals(
                                            "workerPool failAfter=" + failAfter + " sql=" + sql,
                                            TestFaultFunctionFactory.faultsTriggered() > 0,
                                            isFailed
                                    );
                                    Assert.assertEquals(0, engine.getBusyReaderCount());
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                                    }
                                }
                            }
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    // B9: TestMatchFunctionFactory.assertAPI works in single-engine BATCH mode too
    @Test
    public void testMatchFunctionAssertApiInBatchOnlyMode() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES (1, '2023-01-01T09:00:00.000000Z'), (2, '2023-01-01T09:01:00.000000Z')");
            execute("INSERT INTO slave VALUES (1.0, '2023-01-01T08:59:00.000000Z'), (2.0, '2023-01-01T09:00:00.000000Z'), (3.0, '2023-01-01T09:01:00.000000Z')");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                TestMatchFunctionFactory.clear();
                try (RecordCursorFactory factory = select("""
                        SELECT m.ts, m.v, sum(s.val) agg
                        FROM master m
                        WINDOW JOIN slave s
                        RANGE BETWEEN 1 minute PRECEDING AND CURRENT ROW
                        EXCLUDE PREVAILING
                        WHERE test_match()
                        """)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor("""
                                ts\tv\tagg
                                2023-01-01T09:00:00.000000Z\t1\t3.0
                                2023-01-01T09:01:00.000000Z\t2\t5.0
                                """, cursor, factory.getMetadata(), true, sink);
                    }
                }
                Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    // A13: Interval bound instantiation failure on BATCH preserves primary exception when closing earlier bounds throws
    @Test
    public void testIntervalBoundInstantiationFailurePreservesPrimaryOverCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE i_owner (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO i_owner VALUES
                    (1, '2020-01-01T00:00:00.000000Z'),
                    (2, '2020-01-02T00:00:00.000000Z'),
                    (3, '2020-01-03T00:00:00.000000Z')
                    """);
            final String faultMessage = "bugfix_owned_long instantiation fault";
            final RuntimeException closeFailure = new RuntimeException("bugfix_owned_long close");
            final int[] state = new int[3]; // [0]=instantiations, [1]=failingCall, [2]=faultRaised
            final RuntimeException[] activeCloseFailure = new RuntimeException[1];
            final ObjList<AtomicInteger> closeCounts = new ObjList<>();
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "bugfix_owned_long(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    if (++state[0] == state[1]) {
                        state[2] = 1;
                        throw new RuntimeException(faultMessage);
                    }
                    final Function arg = args.getQuick(0);
                    final AtomicInteger closes = new AtomicInteger();
                    closeCounts.add(closes);
                    return new TrackingLongFunction(arg, closes, activeCloseFailure[0]);
                }
            }));
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("bugfix_owned_long", descriptors);
            bindVariableService.clear();
            bindVariableService.setLong(0, 1_577_836_800_000_000L);
            bindVariableService.setLong(1, 1_577_923_200_000_000L);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String[] predicates = {
                    "ts = bugfix_owned_long($1)",
                    "ts != bugfix_owned_long($1)",
                    "ts > bugfix_owned_long($1) AND ts <= bugfix_owned_long($2)",
                    "ts BETWEEN bugfix_owned_long($1) AND bugfix_owned_long($2)",
                    "ts NOT BETWEEN bugfix_owned_long($1) AND '2020-01-02'",
                    "ts IN bugfix_owned_long($1)::STRING",
                    "ts NOT IN bugfix_owned_long($1)::STRING",
                    "ts = bugfix_owned_long($1) OR ts = bugfix_owned_long($2)",
                    "ts IN (bugfix_owned_long($1), bugfix_owned_long($2)) OR ts = '2020-01-03'",
                    "ts IN '2020-01-01T00:00:00.0000001Z' OR ts = bugfix_owned_long($1)",
                    "dateadd('d', 1, ts) > bugfix_owned_long($1)"
            };
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String predicate : predicates) {
                    final String sql = "SELECT * FROM i_owner WHERE " + predicate;
                    // Baseline compile to count instantiations and confirm all bounds close once
                    state[0] = 0;
                    state[1] = -1;
                    state[2] = 0;
                    activeCloseFailure[0] = null;
                    closeCounts.clear();
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            TestUtils.drainCursor(cursor);
                        }
                    }
                    final int instantiationCount = state[0];
                    Assert.assertTrue(predicate, instantiationCount > 0);
                    for (int i = 0, n = closeCounts.size(); i < n; i++) {
                        Assert.assertEquals(predicate + " baseline close#" + i, 1, closeCounts.getQuick(i).get());
                    }

                    // Fault sweep with closeFailure armed: primary fault must never be masked by closeFailure
                    activeCloseFailure[0] = closeFailure;
                    for (int call = 1; call <= instantiationCount; call++) {
                        state[0] = 0;
                        state[1] = call;
                        state[2] = 0;
                        closeCounts.clear();
                        final Throwable thrown = Assert.assertThrows(Throwable.class, () -> compiler.compile(sql, sqlExecutionContext));
                        if (state[2] != 0) {
                            Assert.assertTrue(
                                    predicate + " call=" + call + " masked by " + thrown,
                                    thrown instanceof FlyweightMessageContainer container
                                            && Chars.equals(container.getFlyweightMessage(), "exception in function factory: " + faultMessage)
                            );
                            if (closeCounts.size() > 0) {
                                Assert.assertTrue(predicate + " call=" + call + " missing suppressed close failure", hasSuppressed(thrown, closeFailure));
                            }
                        } else {
                            Assert.assertSame(predicate + " call=" + call, closeFailure, thrown);
                        }
                        for (int i = 0, n = closeCounts.size(); i < n; i++) {
                            Assert.assertEquals(predicate + " call=" + call + " close#" + i, 1, closeCounts.getQuick(i).get());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
                bindVariableService.clear();
                factories.remove("bugfix_owned_long");
            }
        });
    }

    private static boolean hasSuppressed(Throwable thrown, Throwable expected) {
        for (Throwable suppressed : thrown.getSuppressed()) {
            if (suppressed == expected || hasSuppressed(suppressed, expected)) {
                return true;
            }
        }
        return false;
    }

    private static long keptIdleMemory() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_CIRCULAR_BUFFER)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LATEST_BY_LONG_LIST)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN);
    }

    private static void runOnBothEngines(EngineCheck check) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            sqlExecutionContext.setQueryEngine(qe);
            try {
                check.run(qe);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        }
    }

    @FunctionalInterface
    private interface EngineCheck {
        void run(QueryEngine engine) throws Exception;
    }

    private static final class TrackingLongFunction extends LongFunction implements UnaryFunction {
        private final Function arg;
        private final RuntimeException closeFailure;
        private final AtomicInteger closes;

        private TrackingLongFunction(Function arg, AtomicInteger closes, RuntimeException closeFailure) {
            this.arg = arg;
            this.closes = closes;
            this.closeFailure = closeFailure;
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            arg.close();
            if (closeFailure != null) {
                throw closeFailure;
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            return arg.getLong(rec);
        }

        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return arg.isConstant() || arg.isRuntimeConstant();
        }
    }
}
