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

package io.questdb.test.griffin.engine.window;

import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class CadenceWindowFunctionTest extends AbstractCairoTest {

    @Test
    public void testBindVariableStride() throws Exception {
        // cadence(stride) accepts a runtime-constant (bind-variable) stride, read PER-EXECUTION:
        // the SAME compiled factory produces stride-3 vs stride-1 keep-sets as $1 is re-bound
        // between executions, and a runtime out-of-range stride throws at cursor-open (not compile).
        final ObjList<BindVarTuple> cases = new ObjList<>();
        // $1 = 3: byte-identical to the constant cadence(3) case (testStrideNoSeed).
        cases.add(BindVarTuple.ok(
                "stride 3",
                """
                        ts\tv\tkeep
                        1970-01-01T00:00:00.000001Z\t1.0\ttrue
                        1970-01-01T00:00:00.000002Z\t2.0\tfalse
                        1970-01-01T00:00:00.000003Z\t3.0\tfalse
                        1970-01-01T00:00:00.000004Z\t4.0\ttrue
                        1970-01-01T00:00:00.000005Z\t5.0\tfalse
                        1970-01-01T00:00:00.000006Z\t6.0\tfalse
                        1970-01-01T00:00:00.000007Z\t7.0\ttrue
                        1970-01-01T00:00:00.000008Z\t8.0\tfalse
                        1970-01-01T00:00:00.000009Z\t9.0\tfalse
                        1970-01-01T00:00:00.000010Z\t10.0\ttrue
                        """,
                bindVariableService -> bindVariableService.setLong(0, 3)
        ));
        // Re-bind $1 = 1 on the same compiled factory: keepAll -> every row kept. A different result
        // from the stride-3 case above proves the stride is read at execution, not frozen at compile.
        cases.add(BindVarTuple.ok(
                "stride 1 (re-bind, keep all)",
                """
                        ts\tv\tkeep
                        1970-01-01T00:00:00.000001Z\t1.0\ttrue
                        1970-01-01T00:00:00.000002Z\t2.0\ttrue
                        1970-01-01T00:00:00.000003Z\t3.0\ttrue
                        1970-01-01T00:00:00.000004Z\t4.0\ttrue
                        1970-01-01T00:00:00.000005Z\t5.0\ttrue
                        1970-01-01T00:00:00.000006Z\t6.0\ttrue
                        1970-01-01T00:00:00.000007Z\t7.0\ttrue
                        1970-01-01T00:00:00.000008Z\t8.0\ttrue
                        1970-01-01T00:00:00.000009Z\t9.0\ttrue
                        1970-01-01T00:00:00.000010Z\t10.0\ttrue
                        """,
                bindVariableService -> bindVariableService.setLong(0, 1)
        ));
        // Runtime validation mirrors SUBSAMPLE's legacy cursor (including distinct NULL/range errors).
        cases.add(BindVarTuple.fails(
                "stride 0 (runtime below minimum)",
                22,
                "stride must be at least 1",
                bindVariableService -> bindVariableService.setLong(0, 0)
        ));
        cases.add(BindVarTuple.fails(
                "stride above int maximum",
                22,
                "stride exceeds maximum of 2147483647",
                bindVariableService -> bindVariableService.setLong(0, (long) Integer.MAX_VALUE + 1)
        ));
        cases.add(BindVarTuple.fails(
                "stride unset",
                22,
                "stride must be set",
                bindVariableService -> bindVariableService.setLong(0, Numbers.LONG_NULL)
        ));

        assertQuery("select ts, v, cadence($1) over (order by ts) keep from t")
                .ddl("create table t (ts timestamp, v double) timestamp(ts)",
                        "insert into t select x::timestamp, x from long_sequence(10)")
                .timestamp("ts")
                .expectSize()
                .assertBinds(cases);
    }

    @Test
    public void testConstantStrideOutOfRangeFailsAtCompileTime() throws Exception {
        // Fix 2: a constant stride's range is validated at newInstance (compile time), matching the
        // pre-bind-var-support factory and the legacy SUBSAMPLE cursor's own constant handling - not
        // deferred to cursor-open. select(...) below only compiles the query (it never calls
        // factory.getCursor(...)), so a thrown SqlException here proves the failure happened during
        // compilation, not execution.
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            try (RecordCursorFactory ignored = select("select ts, cadence(0) over (order by ts) from t")) {
                Assert.fail("expected compilation to fail for an out-of-range constant stride");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "stride must be at least 1");
                Assert.assertEquals(19, e.getPosition());
            }
            assertQuery("select ts, cadence(2_147_483_648) over (order by ts) from t")
                    .noLeakCheck()
                    .fails(19, "stride exceeds maximum of 2147483647");
            assertQuery("select ts, cadence(null::long) over (order by ts) from t")
                    .noLeakCheck()
                    .fails(23, "stride must be set");
        });
    }

    @Test
    public void testBindVariableWrongTypeRejectedWithFriendlyMessage() throws Exception {
        // A bind variable already bound to a non-numeric type before this query compiles (e.g. reused
        // across differently-shaped statements) must be rejected with SUBSAMPLE's friendly "integer
        // expected for stride" message, not a generic "no matching function" overload error or an
        // uncaught cast failure surfacing later inside init()/pass1.
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
            bindVariableService.clear();
            bindVariableService.setStr(0, "abc");
            try (RecordCursorFactory ignored = select("select ts, cadence($1) over (order by ts) from t")) {
                Assert.fail("expected compilation to fail for a non-numeric bind-variable stride");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "integer expected for stride");
                Assert.assertEquals(19, e.getPosition());
            }
        });
    }

    @Test
    public void testRandomSeedDrawLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table empty_t (ts timestamp, v double) timestamp(ts)");
            execute("create table short_t as (select x::timestamp ts, x::double v from long_sequence(2)) timestamp(ts)");
            execute("create table normal_t as (select x::timestamp ts, x::double v from long_sequence(10)) timestamp(ts)");

            final CountingRnd rnd = new CountingRnd();
            sqlExecutionContext.setRandom(rnd);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ObjList<String> tables = new ObjList<>("empty_t", "short_t", "normal_t");
                for (int tableIndex = 0; tableIndex < tables.size(); tableIndex++) {
                    final String table = tables.getQuick(tableIndex);
                    try (RecordCursorFactory factory = compiler.compile(
                            "select cadence(3, null) over (order by ts) from " + table,
                            sqlExecutionContext).getRecordCursorFactory()) {
                        for (int i = 0; i < 2; i++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    // drain
                                }
                            }
                        }
                    }
                }
                Assert.assertEquals("one nextInt draw per open, including empty/short inputs", 6, rnd.nextIntCalls);
                Assert.assertEquals(0, rnd.nextLongBoundCalls);

                try (RecordCursorFactory factory = compiler.compile(
                        "select cadence(1, null) over (order by ts) from normal_t",
                        sqlExecutionContext).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // drain
                            }
                        }
                    }
                }
                Assert.assertEquals("stride 1 must not consume RNG", 6, rnd.nextIntCalls);
                Assert.assertEquals(0, rnd.nextLongBoundCalls);
            }
        });
    }

    @Test
    public void testSeedBindTypeValidationAndStrideOneUnset() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x::timestamp ts, x::double v from long_sequence(3)) timestamp(ts)");
            final BindVariableService bindVariables = sqlExecutionContext.getBindVariableService();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int stride : new int[]{1, 3}) {
                    bindVariables.clear();
                    bindVariables.setStr(0, "abc");
                    final String query = "select cadence(" + stride + ", $1) over (order by ts) from t";
                    try (RecordCursorFactory ignored = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.fail("expected STRING seed rejection for stride " + stride);
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "integer or NULL expected for seed");
                        Assert.assertEquals(query.indexOf("$1"), e.getPosition());
                    }
                }

                bindVariables.clear();
                bindVariables.setLong(0, Numbers.LONG_NULL);
                try (RecordCursorFactory factory = compiler.compile(
                        "select cadence(1, $1) over (order by ts) from t",
                        sqlExecutionContext).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(3, rows);
                }

                try (RecordCursorFactory factory = compiler.compile(
                        "select cadence(3, $1) over (order by ts) from t",
                        sqlExecutionContext).getRecordCursorFactory()) {
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected unset seed rejection for stride 3");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "seed must be set");
                    }
                }
            }
        });
    }

    @Test
    public void testStrideNoSeed() throws Exception {
        // n=10, stride=3, offset=0 (no seed). keep ordinals: 0, then 3,6,9, then pin last (9 already there).
        // -> ordinals 0,3,6,9 -> rows 1,4,7,10
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            execute("insert into t select x::timestamp, x from long_sequence(10)");
            assertQuery("select ts, v, cadence(3) over (order by ts) keep from t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv\tkeep
                            1970-01-01T00:00:00.000001Z\t1.0\ttrue
                            1970-01-01T00:00:00.000002Z\t2.0\tfalse
                            1970-01-01T00:00:00.000003Z\t3.0\tfalse
                            1970-01-01T00:00:00.000004Z\t4.0\ttrue
                            1970-01-01T00:00:00.000005Z\t5.0\tfalse
                            1970-01-01T00:00:00.000006Z\t6.0\tfalse
                            1970-01-01T00:00:00.000007Z\t7.0\ttrue
                            1970-01-01T00:00:00.000008Z\t8.0\tfalse
                            1970-01-01T00:00:00.000009Z\t9.0\tfalse
                            1970-01-01T00:00:00.000010Z\t10.0\ttrue
                            """);
        });
    }

    @Test
    public void testStrideOne() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            execute("insert into t select x::timestamp, x from long_sequence(3)");
            assertQuery("select ts, v, cadence(1) over (order by ts) keep from t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv\tkeep
                            1970-01-01T00:00:00.000001Z\t1.0\ttrue
                            1970-01-01T00:00:00.000002Z\t2.0\ttrue
                            1970-01-01T00:00:00.000003Z\t3.0\ttrue
                            """);
        });
    }

    @Test
    public void testDeterministicSeedOffset() throws Exception {
        // With a constant seed the offset shifts the stride start deterministically.
        // n=10, stride=3, seed=42: offset computed via the re-homed splitmix64 mix (see
        // CadenceFunctionFactory.CadenceFunction#computeOffset); verified stable and != 0
        // (the actual, observed output of the algorithm - not independently re-derived here).
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            execute("insert into t select x::timestamp, x from long_sequence(10)");
            assertQuery("select ts, v, cadence(3, 42) over (order by ts) keep from t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv\tkeep
                            1970-01-01T00:00:00.000001Z\t1.0\ttrue
                            1970-01-01T00:00:00.000002Z\t2.0\tfalse
                            1970-01-01T00:00:00.000003Z\t3.0\tfalse
                            1970-01-01T00:00:00.000004Z\t4.0\tfalse
                            1970-01-01T00:00:00.000005Z\t5.0\ttrue
                            1970-01-01T00:00:00.000006Z\t6.0\tfalse
                            1970-01-01T00:00:00.000007Z\t7.0\tfalse
                            1970-01-01T00:00:00.000008Z\t8.0\ttrue
                            1970-01-01T00:00:00.000009Z\t9.0\tfalse
                            1970-01-01T00:00:00.000010Z\t10.0\ttrue
                            """);
        });
    }

    @Test
    public void testRandomSeedOffsetKeepsFirstAndLastOrdinal() throws Exception {
        // SEED_MODE_RANDOM (literal NULL seed) draws a fresh random offset per execution, so the
        // full kept-row set varies run to run and can't be asserted exactly. Two invariants always
        // hold regardless of the random offset though: ordinal 0 (the first row) is always kept,
        // and the last row is always pinned (see CadenceFunctionFactory.CadenceFunction#preparePass2).
        // Assert those two deterministic invariants rather than the varying row set.
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            execute("insert into t select x::timestamp, x from long_sequence(10)");
            assertQuery("select count() from (select ts, cadence(3, null) over (order by ts) keep from t) " +
                    "where keep and (ts = '1970-01-01T00:00:00.000001Z' or ts = '1970-01-01T00:00:00.000010Z')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
        });
    }

    @Test
    public void testRejectsNonConstantStride() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            assertQuery("select ts, cadence(v::long) over (order by ts) from t")
                    .noLeakCheck()
                    .fails(20, "stride must be a constant");
        });
    }

    @Test
    public void testExplainPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v double) timestamp(ts)");
            assertQuery("select ts, cadence(3) over (order by ts) from t")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Projection      |       |       1 |
                            |  1 | └─Cached Window |       |       1 |
                            |  2 |   └─Table Scan  | t     |       1 |
                            ------------------------------------------
                            
                              0 - columns: [ts, cadence]
                              1 - functions: [cadence(3)]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("CachedWindowLight\n" +
                            """
                                      unorderedFunctions: [cadence(3) over (order by [ts])]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                    """);
        });
    }

    private static class CountingRnd extends Rnd {
        private int nextIntCalls;
        private int nextLongBoundCalls;

        @Override
        public int nextInt(int boundary) {
            nextIntCalls++;
            return boundary > 1 ? 1 : 0;
        }

        @Override
        public long nextLong(long boundary) {
            nextLongBoundCalls++;
            throw new AssertionError("cadence random offset must use nextInt(boundary)");
        }
    }
}
