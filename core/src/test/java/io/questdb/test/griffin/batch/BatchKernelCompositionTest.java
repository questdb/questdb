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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class BatchKernelCompositionTest extends AbstractCairoTest {
    @Test
    public void testNestedAggregatesPlanInStepsLinearInTheirDepth() throws Exception {
        // each aggregate of the nest reads the column of the one below twice, and the digits of its values grow from those
        // of that column. No call counts the steps that derive digits: the deep nest compiles only when they are linear
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nested AS (SELECT x a, x::DECIMAL(9, 2) d FROM long_sequence(3))");
            String sql = "SELECT a, d FROM nested";
            for (int i = 0; i < 40; i++) {
                sql = "SELECT a, max(d + d) d FROM (" + sql + ") GROUP BY a";
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT sum(d) d FROM (" + sql + ")"); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                final Decimal256 sum = new Decimal256();
                cursor.getRecord().getDecimal256(0, sum);
                sum.setScale(2);
                TestUtils.assertEquals(BigDecimal.valueOf(1 + 2 + 3).setScale(2).multiply(BigDecimal.TWO.pow(40)).toPlainString(), sum.toString());
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNestedProjectionsPlanInStepsLinearInTheirDepth() throws Exception {
        // each projection of the nest reads the column the one below computes three times. Planning asks a call of the
        // expression whether it can fail each time it analyses the expression, so the asks grow by the same number with
        // each level: it analyses the expression of a level once, however often the levels above read its column. The
        // shallow nests come first, so a count that grows with the reads fails before the deep nest compiles
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nested AS (SELECT x a, x::DECIMAL(9, 2) d FROM long_sequence(3))");
            final AnalysisProbe probe = new AnalysisProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("analysis_probe", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String consumer : new String[]{"SELECT a FROM (%s)", "SELECT sum(a) a FROM (%s)", "SELECT a FROM (%s) ORDER BY a"}) {
                    final int[] depths = {4, 8, 12, 40};
                    final long[] asks = new long[depths.length];
                    for (int i = 0; i < depths.length; i++) {
                        probe.asks.set(0);
                        select(String.format(consumer, nest("nested", "a", "analysis_probe(a) * a + a", depths[i]))).close();
                        asks[i] = probe.asks.get();
                        if (i > 1) {
                            Assert.assertEquals(consumer + " depth=" + depths[i], asks[0] + (depths[i] - depths[0]) / 4 * (asks[1] - asks[0]), asks[i]);
                        }
                    }
                    Assert.assertTrue(consumer, asks[1] > asks[0]);
                }

                // the values, against the recurrence in 64-bit arithmetic; the digits of a decimal grow with each level
                // from those of the level below, up to 9 + 40 digits. No call counts the steps that derive digits: the
                // deep nest compiles only when they too are linear, as each level reads the one below twice
                long value = 2;
                for (int i = 0; i < 40; i++) {
                    value = value * value + value;
                }
                Assert.assertNotEquals(Numbers.LONG_NULL, value);
                assertQuery("SELECT a FROM (" + nest("nested", "a", "analysis_probe(a) * a + a", 40) + ") LIMIT 1, 2")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("a\n" + value + "\n");
                assertQuery("SELECT sum(d) d FROM (" + nest("nested", "d", "d + d", 40) + ")")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("d\n" + BigDecimal.valueOf(1 + 2 + 3).setScale(2).multiply(BigDecimal.TWO.pow(40)).toPlainString() + "\n");
            } finally {
                factories.remove("analysis_probe");
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNestedKernelsRespectBatchAndConditionalDemand() throws Exception {
        final Twice probe = new Twice();
        assertMemoryLeak(() -> {
            try (CairoEngine db = new CairoEngine(configuration) {
                @Override
                public Iterable<FunctionFactory> getFunctionFactories() {
                    final ArrayList<FunctionFactory> factories = new ArrayList<>();
                    factories.add(probe);
                    super.getFunctionFactories().forEach(factories::add);
                    return factories;
                }
            }; SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db);
                 SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table k as (select x::int i from long_sequence(10000))", context);
                context.setQueryEngine(QueryEngine.BATCH);
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                assertDemand(compiler, context, probe, "select twice(i)+1 from k", 1, 10000);
                assertDemand(compiler, context, probe, "select 3+(twice(i)*2)-twice(i+1) from k", 1, 20000);
                assertDemand(compiler, context, probe, "select twice(twice(i)+1)-2*i-1 from k", 1, 20000);
                assertDemand(compiler, context, probe, "select twice(i)+1 from k where i%2=1", 2, 5000);
                assertDemand(compiler, context, probe, "select i*2+1 from k where twice(i)+1>0", 1, 10000);
                assertDemand(compiler, context, probe, "select case when i%2=1 then twice(i)+1 else i*2+1 end from k", 1, 5000);
                final String sql = "select twice(i)+(case when i=3 then 'bad' else '1' end)::decimal(4,0)::int from k";
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int pass = 0; pass < 2; pass++) {
                        probe.rows.set(0);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int i = 1; i <= 2; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(2 * i + 1, cursor.getRecord().getInt(0));
                            }
                            final ImplicitCastException failure = Assert.assertThrows(ImplicitCastException.class, () -> {
                                Assert.assertTrue(cursor.hasNext());
                                cursor.getRecord().getInt(0);
                            });
                            TestUtils.assertContains(failure.getFlyweightMessage(), "bad");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWideningAndGuardedOperands() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table w as (select (case when x=1 then 1073741824 else x end)::int i, (x%4)::int d from long_sequence(16))");
            final Twice probe = new Twice();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("twice", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                // Row x=1 has i = 1073741824 (2^30), so twice(i) overflows to INT_NULL; rows x=2..16 yield 2*x.
                final StringSink expectedWidening = new StringSink();
                expectedWidening.put("column\tcolumn1\tcolumn2\n");
                final StringSink expectedRem = new StringSink();
                expectedRem.put("column\n");
                final StringSink expectedRound = new StringSink();
                expectedRound.put("round\n");
                for (int x = 1; x <= 16; x++) {
                    final int td = 2 * (x % 4);
                    if (x == 1) {
                        expectedWidening.put("null\tnull\tnull\n");
                        expectedRem.put("null\n");
                        expectedRound.put("null\n");
                    } else {
                        final int ti = 2 * x;
                        final int plus1 = ti + 1;
                        expectedWidening.put((long) plus1).put('\t').put((float) plus1).put('\t').put((double) plus1).put('\n');
                        if (td == 0) {
                            expectedRem.put("null\n");
                        } else {
                            expectedRem.put(ti % td).put('\n');
                        }
                        expectedRound.put((double) ti).put('\n');
                    }
                }
                assertCalls(probe, "select twice(i)+1::long, twice(i)+1::float4, twice(i)+1::double from w", 48, expectedWidening);
                assertCalls(probe, "select twice(i)%twice(d) from w", 31, expectedRem);
                assertCalls(probe, "select twice(i)::long % twice(d)::long from w", 28, expectedRem);
                assertCalls(probe, "select round(twice(i), twice(d)) from w", 31, expectedRound);
            } finally {
                factories.remove("twice");
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static void assertCalls(Twice probe, String sql, int rows, CharSequence expected) throws SqlException {
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            for (int pass = 0; pass < 2; pass++) {
                probe.rows.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                }
                Assert.assertEquals(sql, rows, probe.rows.get());
            }
        }
    }

    private static void assertDemand(SqlCompiler compiler, SqlExecutionContext context, Twice probe, String sql, int step, int rows) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int pass = 0; pass < 2; pass++) {
                probe.rows.set(0);
                final MemoryTracker tracker;
                try (RecordCursor cursor = factory.getCursor(context)) {
                    tracker = context.getMemoryTracker();
                    for (int i = 1; i <= 10000; i += step) {
                        Assert.assertTrue(sql, cursor.hasNext());
                        Assert.assertEquals(sql, i * 2 + 1, cursor.getRecord().getInt(0));
                    }
                    Assert.assertFalse(sql, cursor.hasNext());
                }
                Assert.assertEquals(sql, 0, tracker.getUsed());
                Assert.assertEquals(sql, rows, probe.rows.get());
            }
        }
    }

    /**
     * {@code depth} projections over {@code table}, each of which computes {@code expression} of the column
     * {@code column} the one below computes, under the same name.
     */
    private static String nest(String table, String column, String expression, int depth) {
        String sql = "SELECT " + column + " FROM " + table;
        for (int i = 0; i < depth; i++) {
            sql = "SELECT " + expression + " " + column + " FROM (" + sql + ")";
        }
        return sql;
    }

    /**
     * {@code analysis_probe(a)}: its argument; it counts how often planning asks whether a call of it can fail.
     */
    private static final class AnalysisProbe implements HostFunctionFactory {
        private final AtomicLong asks = new AtomicLong();

        @Override
        public boolean canReadAhead() {
            asks.incrementAndGet();
            return true;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.LONG;
        }

        @Override
        public String getSignature() {
            return "analysis_probe(L)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            return args.getQuick(0);
        }
    }

    private static final class Twice implements HostFunctionFactory {
        // the rows the function read
        private final AtomicInteger rows = new AtomicInteger();

        @Override
        public boolean canReadAhead() {
            return true;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.INT;
        }

        @Override
        public String getSignature() {
            return "twice(I)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            final Function value = args.getQuick(0);
            class Scalar extends IntFunction implements UnaryFunction {
                @Override
                public Function getArg() {
                    return value;
                }

                @Override
                public int getInt(Record record) {
                    rows.incrementAndGet();
                    return 2 * value.getInt(record);
                }
            }
            return new Scalar();
        }
    }
}
