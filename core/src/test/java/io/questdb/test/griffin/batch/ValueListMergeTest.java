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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The batch engine merges the tests of one value against constants into one list. The LEGACY engine, which evaluates every
 * test, is the reference of the rows.
 */
public class ValueListMergeTest extends AbstractCairoTest {

    @Test
    public void testChainOfManyValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, ('s' || x)::SYMBOL sym FROM long_sequence(200))");
            final StringBuilder excluded = new StringBuilder("sym != 's1'");
            final StringBuilder listed = new StringBuilder("x = 1");
            for (int i = 2; i <= 20_000; i++) {
                if (i % 2 == 0) {
                    excluded.append(" AND sym != 's").append(i).append('\'');
                } else {
                    listed.append(" OR ").append(i).append(" = x");
                }
            }
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT count(), sum(x) FROM t WHERE " + excluded).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        count\tsum
                        99\t9999
                        """);
                assertQuery("SELECT count(), sum(x) FROM t WHERE " + listed).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        count\tsum
                        100\t10000
                        """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testEveryTypeDecidesAlike() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, b BYTE, sh SHORT, i INT, l LONG, c CHAR, ip IPv4, u UUID, h LONG256, s STRING, v VARCHAR, y SYMBOL)");
            execute("""
                    INSERT INTO t VALUES
                    (1, 0, 0, 0, 0, 'a', '0.0.0.1', '11111111-1111-1111-1111-111111111111', 0x00, '', '', ''),
                    (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                    (3, -128, -32768, -2147483647, -9223372036854775807, 'b', '255.255.255.255', '22222222-2222-2222-2222-222222222222', 0x01, 'a', 'a', 'a'),
                    (4, 127, 32767, 2147483647, 9223372036854775807, 'z', '128.0.0.0', '33333333-3333-3333-3333-333333333333', 0xff, 'b', 'b', 'b'),
                    (5, 1, 1, 1, 1, 'ż', '1.1.1.1', 'ffffffff-ffff-ffff-ffff-ffffffffffff', 0x02, 'żółć 😀', 'żółć 😀', 'żółć 😀'),
                    (6, 5, 5, 5, 5, '5', '0.0.0.5', '55555555-5555-5555-5555-555555555555', 0x05, 'a text of more than twelve bytes', 'a text of more than twelve bytes', 'a text of more than twelve bytes')
                    """);
            assertMerged("b", "0", "-128", "127", "300", "null::INT");
            assertMerged("sh", "0", "-32768", "32767", "70000", "null::INT");
            assertMerged("i", "0", "-2147483647", "2147483647", "5L", "null");
            assertMerged("l", "0", "-9223372036854775807", "9223372036854775807", "null::INT", "null");
            assertMerged("i + 1", "1", "6", "null", "2::SHORT", "3::BYTE");
            assertMerged("c", "'a'", "'ż'", "'5'", "'q'");
            assertMerged("ip", "'0.0.0.1'", "'255.255.255.255'", "'1.1.1.1'::IPv4", "'9.9.9.9'");
            assertMerged("u", "'11111111-1111-1111-1111-111111111111'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID",
                    "'99999999-9999-9999-9999-999999999999'");
            assertMerged("h", "0x00", "0xff", "0x05", "0x77");
            for (String key : new String[]{"s", "v", "y", "lower(s)", "upper(v)"}) {
                assertMerged(key, "''", "'a'", "'żółć 😀'", "'a text of more than twelve bytes'::VARCHAR", "null", "'A'", "'absent'");
            }
        });
    }

    @Test
    public void testJoinConditionsOverColumnsThatNothingElseReads() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            // the condition stays above the outer join, whose output does not hold its column
            assertMatchesLegacy("SELECT b.l, count() r FROM t a FULL JOIN t b ON a.i = b.i JOIN t c ON c.i = b.i WHERE a.s <> 'a' AND a.s <> 'b' ORDER BY 1");
            assertMatchesLegacy("SELECT b.l, count() r FROM t a RIGHT JOIN t b ON a.i = b.i AND (a.l + b.l = 3 OR a.l + b.l = 4) ORDER BY 1");
            assertMatchesLegacy("SELECT b.l, count() r FROM t a FULL JOIN t b ON a.i = b.i WHERE a.l + b.l = 3 OR a.l + b.l = 4 OR a.l + b.l IS NULL ORDER BY 1");
            assertMatchesLegacy("SELECT b.l, count() r FROM t a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) u(x) LEFT JOIN t b ON a.i = b.i AND (u.x::INT = 1 OR u.x::INT = 2) ORDER BY 1");
            // the other joins read their columns the same way
            assertMatchesLegacy("SELECT a.l, sum(b.l) r FROM t a WINDOW JOIN t b ON a.i = b.i AND (b.s = 'a' OR b.s = 'b') "
                    + "RANGE BETWEEN 9 days PRECEDING AND 9 days FOLLOWING ORDER BY 1, 2");
        });
    }

    @Test
    public void testListTakesThePlaceOfItsFirstTest() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            assertBatchPlan("SELECT * FROM t WHERE i != 1 AND l > 0 AND i NOT IN (2, 3) AND s != 'a' AND 4 != i AND s != 'b'",
                    "filter: i NOT IN (1, 2, 3, 4) AND l > 0 AND s NOT IN ('a', 'b')");
            assertBatchPlan("SELECT * FROM t WHERE i = 1 OR s = 'a' OR i IN (2, 3) OR l > 5", "filter: i IN (1, 2, 3) OR s = 'a' OR l > 5");
        });
    }

    @Test
    public void testNestedChains() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            assertMatchesLegacy("SELECT i, CASE WHEN i = 1 OR i = 2 THEN 'low' WHEN i != 3 AND i != 4 THEN 'other' ELSE 'high' END r FROM t ORDER BY i, l");
            assertMatchesLegacy("SELECT i, l FROM t WHERE ((i = 1 OR i = 2) AND l != 3) AND (l != 4 AND (s = 'a' OR s = 'b' OR i = 7)) ORDER BY i, l");
            assertMatchesLegacy("SELECT i, sum(l) FILTER (WHERE s = 'a' OR s = 'b') r FROM t WHERE NOT (i = 1 OR i = 2) ORDER BY i");
            assertMatchesLegacy("SELECT a.i, b.l FROM t a LEFT JOIN t b ON a.i = b.i AND (a.l + b.l = 3 OR a.l + b.l = 4) ORDER BY 1, 2");
        });
    }

    @Test
    public void testTestsThatAListDecidesOtherwiseStay() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            for (String chain : new String[]{
                    // equal within a tolerance
                    "d = 1.0 OR d = 2.0",
                    // a list reads the text as a day
                    "ts = '1970-01-01' OR ts = '1970-01-02'",
                    // a value for each test
                    "rnd_int(1, 9, 0) = 1 OR rnd_int(1, 9, 0) = 2",
                    // no constants
                    "i = l OR i = l + 1",
                    "i = 1 OR l = 1",
                    "i = 1 AND i = 2",
                    "i != 1 OR i != 2"
            }) {
                TestUtils.assertNotContains(batchPlan("SELECT * FROM t WHERE " + chain), " IN (");
            }
            assertMatchesLegacy("SELECT i, l FROM t WHERE d = 1.00000000001 OR d = 2.0 ORDER BY i, l");
            assertMatchesLegacy("SELECT i, l FROM t WHERE ts = '1970-01-01' OR ts = '1970-01-02' ORDER BY i, l");
        });
    }

    @Test
    public void testObservedAndFallibleBarriersAndOverriddenNotIn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, i INT, s STRING)");
            execute("INSERT INTO t VALUES (1, 1, '1'), (2, 2, 'bad'), (3, 3, '3'), (4, 1, 'bad'), (5, 2, '2')");

            final AtomicInteger valCalls = new AtomicInteger();
            final AtomicInteger predCalls = new AtomicInteger();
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
            final ObjList<FunctionFactoryDescriptor> predDesc = new ObjList<>();
            predDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "obs_pred(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            predCalls.incrementAndGet();
                            return arg.getInt(rec) == 99;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_val", valDesc);
            engine.getFunctionFactoryCache().getFactories().put("obs_pred", predDesc);
            try {
                // M1a: observed key must NOT merge obs_val(i) = 1 OR obs_val(i) = 2 into IN
                final String obsKeySql = "SELECT id FROM t WHERE obs_val(i) = 1 OR obs_val(i) = 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(obsKeySql), " IN (");
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                valCalls.set(0);
                print(QueryEngine.LEGACY, obsKeySql, expected);
                final int legacyValCalls = valCalls.get();
                valCalls.set(0);
                print(QueryEngine.BATCH, obsKeySql, actual);
                TestUtils.assertEquals(obsKeySql, expected, actual);
                Assert.assertEquals(legacyValCalls, valCalls.get());

                // M1b: non-adjacent tests must NOT merge across an observed OR/AND barrier
                final String obsOrBarrier = "SELECT id FROM t WHERE i = 1 OR obs_pred(i) OR i = 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(obsOrBarrier), " IN (");
                expected.clear();
                actual.clear();
                predCalls.set(0);
                print(QueryEngine.LEGACY, obsOrBarrier, expected);
                final int legacyOrCalls = predCalls.get();
                predCalls.set(0);
                print(QueryEngine.BATCH, obsOrBarrier, actual);
                TestUtils.assertEquals(obsOrBarrier, expected, actual);
                Assert.assertEquals(legacyOrCalls, predCalls.get());

                final String obsAndBarrier = "SELECT id FROM t WHERE i != 1 AND NOT obs_pred(i) AND i != 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(obsAndBarrier), " NOT IN (");
                expected.clear();
                actual.clear();
                print(QueryEngine.LEGACY, obsAndBarrier, expected);
                predCalls.set(0);
                print(QueryEngine.BATCH, obsAndBarrier, actual);
                TestUtils.assertEquals(obsAndBarrier, expected, actual);
                // Rows 2 (i=2), 3 (i=3), 5 (i=2) pass i != 1, so obs_pred must evaluate on all 3 rows (not 1).
                Assert.assertEquals(3, predCalls.get());

                // Fallible barrier: i = 2 with s = 'bad' must still evaluate s = 99 (implicit STRING->INT cast) and fail on both engines
                final String fallibleBarrier = "SELECT id FROM t WHERE i = 1 OR s = 99 OR i = 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(fallibleBarrier), " IN (");
                assertImplicitCastFailure(fallibleBarrier, "inconvertible value: `bad`");

                // Non-adjacent fallible terms separated by an intervening guard must NOT merge across the guard,
                // while adjacent fallible terms after a guard still merge safely without evaluating on guarded-out rows.
                final String nonAdjacentFallible = "SELECT id FROM t WHERE s != 'bad' AND s::DECIMAL(10, 2)::INT != 1 AND i != 9 AND s::DECIMAL(10, 2)::INT != 3 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(nonAdjacentFallible), " NOT IN (");
                assertMatchesLegacy(nonAdjacentFallible);

                final String adjacentFallible = "SELECT id FROM t WHERE s != 'bad' AND s::DECIMAL(10, 2)::INT != 1 AND s::DECIMAL(10, 2)::INT != 3 ORDER BY id";
                TestUtils.assertContains(batchPlan(adjacentFallible), " NOT IN (");
                assertMatchesLegacy(adjacentFallible);

                // A trailing fallible term must NOT be pulled ahead of an intervening guard
                // (even rows have s = 'bad', so id % 2 != 0 in AND and id % 2 = 0 in OR guard s != 99 / s = 99).
                final String fallibleBehindAndGuard = "SELECT id FROM t WHERE s != '1' AND id % 2 != 0 AND s != 99 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(fallibleBehindAndGuard), " NOT IN (");
                assertMatchesLegacy(fallibleBehindAndGuard);

                final String fallibleBehindOrGuard = "SELECT id FROM t WHERE s = '1' OR id % 2 = 0 OR s = 99 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(fallibleBehindOrGuard), " IN (");
                assertMatchesLegacy(fallibleBehindOrGuard);

                // Non-adjacent i != 2 must NOT jump ahead of the fallible s::DECIMAL(10, 2)::INT != 9 barrier
                // (row 2 has i=2, s='bad', so BOTH LEGACY and BATCH must reach the cast and fail).
                final String infallibleAroundFallibleGuard = "SELECT id FROM t WHERE i != 1 AND s::DECIMAL(10, 2)::INT != 9 AND i != 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(infallibleAroundFallibleGuard), " NOT IN (");
                assertImplicitCastFailure(infallibleAroundFallibleGuard, "inconvertible value: `bad`");
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_val");
                engine.getFunctionFactoryCache().getFactories().remove("obs_pred");
            }

            // M2: NOT (x IN (...)) where inner IN is overridden by a custom factory (non-intrinsic) must NOT merge
            final AtomicInteger customInCalls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> existingIn = engine.getFunctionFactoryCache().getFactories().get("in");
            final ObjList<FunctionFactoryDescriptor> overriddenIn = new ObjList<>();
            overriddenIn.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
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
                    return "in(IV)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function lhs = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            customInCalls.incrementAndGet();
                            return lhs.getInt(rec) == 1;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("in", overriddenIn);
            try {
                final String notInSql = "SELECT id FROM t WHERE i != 3 AND NOT (i IN (2, 99)) ORDER BY id";
                TestUtils.assertContains(batchPlan(notInSql), "i != 3 AND ");
                customInCalls.set(0);
                final StringSink expected = new StringSink();
                print(QueryEngine.LEGACY, notInSql, expected);
                final int legacyInCalls = customInCalls.get();
                Assert.assertTrue(legacyInCalls > 0);
                customInCalls.set(0);
                final StringSink actual = new StringSink();
                print(QueryEngine.BATCH, notInSql, actual);
                TestUtils.assertEquals(notInSql, expected, actual);
                Assert.assertEquals(legacyInCalls, customInCalls.get());
            } finally {
                engine.getFunctionFactoryCache().getFactories().put("in", existingIn);
            }
        });
    }

    private static String join(String key, String operator, String[] values, String conjunction) {
        final StringSink sink = new StringSink();
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sink.put(conjunction);
            }
            // every second test names the constant first
            if (i % 2 == 0) {
                sink.put(key).put(operator).put(values[i]);
            } else {
                sink.put(values[i]).put(operator).put(key);
            }
        }
        return sink.toString();
    }

    private void assertBatchPlan(String sql, String filter) throws Exception {
        TestUtils.assertContains(batchPlan(sql), filter);
        assertMatchesLegacy(sql + " ORDER BY i, l");
    }

    private void assertMatchesLegacy(String sql) throws Exception {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        print(QueryEngine.LEGACY, sql, expected);
        print(QueryEngine.BATCH, sql, actual);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private void assertImplicitCastFailure(String sql, String expectedMessage) throws Exception {
        assertImplicitCastFailure(QueryEngine.LEGACY, sql, expectedMessage);
        assertImplicitCastFailure(QueryEngine.BATCH, sql, expectedMessage);
    }

    private void assertImplicitCastFailure(QueryEngine queryEngine, String sql, String expectedMessage) throws Exception {
        try {
            print(queryEngine, sql, new StringSink());
            Assert.fail("expected cast failure on " + queryEngine + ": " + sql);
        } catch (ImplicitCastException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    /**
     * Tests the key against the values in chains of either kind, in a projection and in a filter.
     */
    private void assertMerged(String key, String... values) throws Exception {
        final String any = join(key, " = ", values, " OR ");
        final String none = join(key, " != ", values, " AND ");
        for (String chain : new String[]{any, none, any + " OR " + key + " IN (" + values[0] + ", " + values[1] + ")",
                none + " AND " + key + " NOT IN (" + values[1] + ")"}) {
            assertMatchesLegacy("SELECT x, " + key + " k, " + chain + " r FROM t ORDER BY x");
            assertMatchesLegacy("SELECT x FROM t WHERE " + chain + " ORDER BY x");
            final String plan = batchPlan("SELECT x FROM t WHERE " + chain);
            TestUtils.assertContains(plan, " IN (");
            TestUtils.assertNotContains(plan, " OR ");
            TestUtils.assertNotContains(plan, " AND ");
        }
    }

    private String batchPlan(String sql) throws Exception {
        final StringSink plan = new StringSink();
        print(QueryEngine.BATCH, "EXPLAIN " + sql, plan);
        return plan.toString();
    }

    private void createSmallTable() throws Exception {
        execute("CREATE TABLE t AS (SELECT (x % 10)::INT i, x % 7 l, (x % 5)::DOUBLE d, (CASE WHEN x % 3 = 0 THEN 'a' WHEN x % 3 = 1 THEN 'b' ELSE 'c' END) s, "
                + "(x * 43_200_000_000)::TIMESTAMP ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY MONTH");
    }

    private void print(QueryEngine queryEngine, String sql, StringSink sink) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try {
            printSql(sql, sink);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }
}
