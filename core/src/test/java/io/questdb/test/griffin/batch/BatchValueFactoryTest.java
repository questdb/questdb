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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchExpressionCompiler;
import io.questdb.griffin.batch.BatchKernel;
import io.questdb.griffin.batch.BatchKernelFactory;
import io.questdb.griffin.batch.FixedWidthKernel;
import io.questdb.griffin.batch.TextKernel;
import io.questdb.griffin.batch.Utf8Result;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.str.LowerFunctionFactory;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.eq.AbstractEqBinaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class BatchValueFactoryTest extends AbstractCairoTest {
    @Test
    public void testAggregateKernelArgumentsKeepDemandAcrossWalWait() throws Exception {
        assertMemoryLeak(() -> {
            final BranchProbe probe = new BranchProbe();
            // the polls count the values read up to the WAL wait: the scan reads the column on the driver, whose window the
            // first poll serves at once
            try (CairoEngine db = probeEngine(new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getBatchReadWorkerCount() {
                    return 0;
                }
            }, probe);
                 SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db);
                 SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table inputs as (select x::int i from long_sequence(4))", context);
                db.execute("create table barrier (ts timestamp) timestamp(ts) partition by day wal", context);
                context.setQueryEngine(QueryEngine.BATCH);
                final String sql = "select first(branch_probe(1,i)), "
                        + "sum(branch_probe(2,i)::long + case when i<>2 or wait_wal_table('barrier') then i else 0 end) from inputs";
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int pass = 0; pass < 2; pass++) {
                        db.execute("insert into barrier values (0)", context);
                        probe.events.clear();
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            // the first poll suspends at the WAL wait
                            Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                            Assert.assertNotNull(wait.get());
                            final List<String> prefix = List.of("1:1", "2:1", "2:2");
                            Assert.assertEquals(prefix, probe.reads());
                            Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                            Assert.assertEquals(prefix, probe.reads());
                            TestUtils.drainWalQueue(db);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getInt(0));
                            Assert.assertEquals(20, cursor.getRecord().getLong(1));
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(List.of("1:1", "2:1", "2:2", "2:3", "2:4"), probe.reads());
                        } finally {
                            TaskWait.enter(previous);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAdministrativeFunctionsBindEvenOnUnselectedBranches() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            execute("create table admin_target (v int)");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)) {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(mode);
                    for (String action : new String[]{
                            "dump_memory_usage()", "dump_thread_stacks()", "flush_query_cache()", "reload_config()",
                            "simulate_crash('0')", "simulate_warnings('DISK FULL','test')", "rnd_log(1,0.0)",
                            "hydrate_table_metadata('admin_target')"
                    }) {
                        context.with(sqlExecutionContext.getSecurityContext());
                        final String sql = "select case when x<0 then " + action + " else false end from long_sequence(2)";
                        try (RecordCursorFactory factory = select(sql, context)) {
                            context.with(DenyAllSecurityContext.INSTANCE);
                            final CairoException error = Assert.assertThrows(action, CairoException.class, () -> {
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    cursor.hasNext();
                                }
                            });
                            TestUtils.assertContains(error.getFlyweightMessage(), "permission denied");
                            context.with(sqlExecutionContext.getSecurityContext());
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                for (int i = 0; i < 2; i++) {
                                    Assert.assertTrue(action, cursor.hasNext());
                                    Assert.assertFalse(action, cursor.getRecord().getBool(0));
                                }
                                Assert.assertFalse(action, cursor.hasNext());
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testComparisonAliasesExecuteTheirDelegate() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger reads = new AtomicInteger();
            final AtomicInteger filterBatches = new AtomicInteger();
            final AtomicInteger projectionBatches = new AtomicInteger();
            final AtomicInteger selectedRows = new AtomicInteger();
            try (CairoEngine db = new CairoEngine(configuration) {
                @Override
                public Iterable<FunctionFactory> getFunctionFactories() {
                    final ArrayList<FunctionFactory> functions = new ArrayList<>();
                    functions.add(new ParityComparison(true, reads, filterBatches, projectionBatches, selectedRows));
                    functions.add(new ParityComparison(false, reads, filterBatches, projectionBatches, selectedRows));
                    super.getFunctionFactories().forEach(functions::add);
                    return functions;
                }
            }; SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db); SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table pairs (l int, r int, ts timestamp, active boolean) timestamp(ts) partition by day", context);
                db.execute("insert into pairs values (1,2,1,true),(2,1,2,false),(1,3,3,true),(null,3,4,false),(null,null,5,true)", context);
                final String sql = "select l=r,l!=r,l<>r,l<r,l>=r,l>r,l<=r from pairs";
                final String[] expected = {"0110110", "0111001", "1000101", "0110000", "1000101"};
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(mode);
                    reads.set(0);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        for (String row : expected) {
                            Assert.assertTrue(cursor.hasNext());
                            for (int i = 0; i < row.length(); i++) {
                                Assert.assertEquals(mode + " " + row + " column " + i, row.charAt(i) == '1', cursor.getRecord().getBool(i));
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(mode == QueryEngine.LEGACY ? 35 : 0, reads.get());
                        Assert.assertEquals(mode == QueryEngine.BATCH ? 7 : 0, projectionBatches.get());
                    }
                }
                context.setQueryEngine(QueryEngine.BATCH);
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                assertTimes(compiler, context, "active and l = r", 3, 5);
                Assert.assertEquals(3, selectedRows.get());
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                context.setParquetRowGroupPruningEnabled(true);
                db.execute("insert into pairs values (2,3,'1970-01-02',false)", context);
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        db.execute("alter table pairs convert partition to parquet list '1970-01-01'", context);
                    }
                    filterBatches.set(0);
                    assertTimes(compiler, context, "l = r", 3, 5);
                    Assert.assertTrue(filterBatches.get() > 0);
                    assertTimes(compiler, context, "l <= r and r <= l", 3, 5);
                    assertTimes(compiler, context, "l = 101", 1, 3);
                    assertTimes(compiler, context, "l=101 or l=103", 1, 3);
                    assertTimes(compiler, context, "not (l>=102)", 4, 5);
                }
            }
        });
    }

    @Test
    public void testTextOverloadOwnsItsResultTypeAndNestedEvaluation() throws Exception {
        assertMemoryLeak(() -> {
            final MarkedLower lower = new MarkedLower();
            try (CairoEngine db = probeEngine(lower);
                 SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db);
                 SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table words (s string, i int)", context);
                db.execute("insert into words values ('AbC',1),('skip',2),(null,3),('猫',4)", context);
                final String sql = "select lower(s),length(lower(s)) from words where i<>2";
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(mode);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        Assert.assertEquals(ColumnType.VARCHAR, factory.getMetadata().getColumnType(0));
                        for (int pass = 0; pass < 2; pass++) {
                            lower.scalarReads.set(0);
                            lower.kernelReads.set(0);
                            try (RecordCursor rows = factory.getCursor(context)) {
                                final Record row = rows.getRecord();
                                for (String text : new String[]{"!AbC", null, "!猫"}) {
                                    Assert.assertTrue(rows.hasNext());
                                    final Utf8Sequence actual = row.getVarcharA(0);
                                    Assert.assertEquals(text, actual == null ? null : actual.toString());
                                    Assert.assertEquals(text == null ? -1 : text.length(), row.getInt(1));
                                }
                                Assert.assertFalse(rows.hasNext());
                            }
                            Assert.assertEquals(mode == QueryEngine.BATCH ? 6 : 0, lower.kernelReads.get());
                            Assert.assertEquals(mode == QueryEngine.LEGACY ? 6 : 0, lower.scalarReads.get());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testCustomAndKeepsItsOperandsThroughFilterAndJoinBinding() throws Exception {
        assertMemoryLeak(() -> {
            final TruePredicate conjunction = new TruePredicate("and(TT)");
            try (CairoEngine db = probeEngine(conjunction);
                 SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db);
                 SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table ints as (select x::int i from long_sequence(4))", context);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(mode);
                    conjunction.reads.set(0);
                    assertCount(compiler, context, "select count(*) from ints where i>0 and false", 4);
                    assertCount(compiler, context, "select count(*) from ints a join ints b on a.i=b.i and a.i<0", 16);
                    assertCount(compiler, context, "select count(*) from ints a join ints b on a.i=b.i where b.i<3", 2);
                    Assert.assertEquals(mode == QueryEngine.BATCH ? 20 : 0, conjunction.reads.get());
                }
            }
        });
    }

    @Test
    public void testOverriddenOperatorPreservesGroupingOfConstants() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine db = probeEngine(new Nand());
                 SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db);
                 SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table bools (v boolean)", context);
                db.execute("insert into bools values(true),(false)", context);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(mode);
                    assertCount(compiler, context, "select count(*) from bools where (v and true) and false", 2);
                    assertCount(compiler, context, "select count(*) from bools where v and (true and false)", 1);
                }
            }
        });
    }

    @Test
    public void testCustomEqualitySurvivesJoinKeysAndScanPruning() throws Exception {
        assertMemoryLeak(() -> {
            final TruePredicate integer = new TruePredicate("=(II)");
            final TruePredicate symbol = new TruePredicate("=(KS)");
            final TruePredicate timestamp = new TruePredicate("=(NN)");
            try (CairoEngine db = probeEngine(integer, symbol, timestamp);
                 SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db);
                 SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table t (i int,k symbol index,ts timestamp) timestamp(ts) partition by day", context);
                db.execute("insert into t values(1,'aa',1),(2,'bb',2),(3,'cc',3),(4,'dd',86400000001L)", context);
                for (int format = 0; format < 2; format++) {
                    if (format == 1) {
                        db.execute("alter table t convert partition to parquet list '1970-01-01'", context);
                    }
                    for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        context.setJitMode(jit);
                        context.setQueryEngine(QueryEngine.BATCH);
                        for (String join : new String[]{"on a.i=b.i", "on (i)"}) {
                            integer.reads.set(0);
                            assertCount(compiler, context, "select count(*) from t a join t b " + join, 16);
                            Assert.assertEquals(16, integer.reads.get());
                        }
                        final SqlException unsupported = Assert.assertThrows(SqlException.class,
                                () -> compiler.compile("select a.i from t a asof join t b on a.i=b.i", context));
                        TestUtils.assertContains(unsupported.getFlyweightMessage(), "unsupported ASOF join expression");
                        symbol.reads.set(0);
                        assertCount(compiler, context, "select count(*) from t where k='bb'", 4);
                        Assert.assertEquals(4, symbol.reads.get());
                        timestamp.reads.set(0);
                        assertCount(compiler, context, "select count(*) from t where ts=2::timestamp", 4);
                        assertCount(compiler, context, "select count(*) from t where ts='1970-01-01T00:00:00.000001001'::timestamp_ns", 4);
                        Assert.assertEquals(8, timestamp.reads.get());
                    }
                }
            }
        });
    }

    private static void assertCount(SqlCompiler compiler, SqlExecutionContext context, String sql, long count) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(sql, cursor.hasNext());
            Assert.assertEquals(sql, count, cursor.getRecord().getLong(0));
            Assert.assertFalse(sql, cursor.hasNext());
        }
    }

    @Test
    public void testConditionalOverloadsEvaluateOnlyDemandedArguments() throws Exception {
        assertMemoryLeak(() -> {
            final BranchProbe probe = new BranchProbe();
            try (CairoEngine db = probeEngine(probe);
                 SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db);
                 SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table branches as (select x::int i, x%2=1 active from long_sequence(4))", context);
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                for (String expression : new String[]{
                        "active and branch_probe(1,i)>0",
                        "active or branch_probe(1,i)>0",
                        "case when i=1 then branch_probe(1,i) when i>1 then branch_probe(2,i) else branch_probe(9,i) end",
                        "coalesce(case when active then branch_probe(1,i) end,branch_probe(2,i),branch_probe(9,i))",
                        "case branch_probe(1,i) when 1 then branch_probe(2,i) when 1.25 then branch_probe(9,i) else branch_probe(3,i) end"
                }) {
                    assertBranchTrace(compiler, context, probe, expression, null);
                }
                for (String[] pair : new String[][]{
                        {"'a'::char", "'b'::char"}, {"1.25m", "1.50m"}, {"1.25d", "1.50d"},
                        {"'1.2.3.4'::ipv4", "'1.2.3.5'::string"}, {"11", "13"}, {"11L", "13L"},
                        {"'alpha'::string", "'beta'::string"}, {"'alpha'::varchar", "'beta'::varchar"},
                        {"cast(11 as long256)", "cast(13 as long256)"}
                }) {
                    final String left = "case when i=1 then null when branch_probe(1,i)>0 then " + pair[0]
                            + " when branch_probe(9,i)=0 then " + pair[0] + " end";
                    final String right = "case when branch_probe(2,i)>0 then " + pair[1]
                            + " when branch_probe(9,i)=0 then " + pair[1] + " end";
                    assertBranchTrace(compiler, context, probe, "nullif(" + left + "," + right + ")",
                            "case when i=1 then null else " + pair[0] + " end");
                }
            }
        });
    }

    private static void assertBranchTrace(SqlCompiler compiler, SqlExecutionContext context, BranchProbe probe, String expression, String reference) throws SqlException {
        final String sql = "select " + expression + " v from branches";
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        probe.events.clear();
        TestUtils.printSqlWithTypes(compiler, context, sql, expected);
        final List<String> reads = List.copyOf(probe.events);
        Assert.assertFalse(sql, reads.isEmpty());
        if (reference != null) {
            TestUtils.printSqlWithTypes(compiler, context, "select " + reference + " v from branches", actual);
            TestUtils.assertEquals(expected, actual);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        probe.events.clear();
        TestUtils.printSqlWithTypes(compiler, context, sql, actual);
        TestUtils.assertEquals(expected, actual);
        Assert.assertEquals(sql, reads, probe.reads());
    }

    @Test
    public void testProjectionDeliversRowsBeforeAKernelError() throws Exception {
        assertMemoryLeak(() -> {
            final BranchProbe probe = new BranchProbe();
            try (CairoEngine db = probeEngine(probe); SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db); SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table branches as (select x::int i from long_sequence(4))", context);
                context.setQueryEngine(QueryEngine.BATCH);
                for (boolean limited : new boolean[]{false, true}) {
                    final String sql = "select branch_probe(8,i) from branches" + (limited ? " limit 2" : "");
                    try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor cursor = plan.getCursor(context)) {
                        for (int i = 1; i <= 2; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(i, cursor.getRecord().getInt(0));
                        }
                        if (limited) {
                            Assert.assertFalse(cursor.hasNext());
                        } else {
                            final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                                if (cursor.hasNext()) {
                                    cursor.getRecord().getInt(0);
                                }
                            });
                            TestUtils.assertContains(e.getFlyweightMessage(), "invalid value 3");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testConditionalStateLifetime() throws Exception {
        assertMemoryLeak(() -> {
            final BranchProbe probe = new BranchProbe();
            try (CairoEngine db = probeEngine(probe); SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db); SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("create table branches as (select x::int i from long_sequence(3))", context);
                context.setQueryEngine(QueryEngine.BATCH);
                final String sql = "select case when i<3 then branch_probe(1,i) when i=3 then branch_probe(2,i) "
                        + "else branch_probe(9,i) end from branches";
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    probe.events.clear();
                    for (int pass = 0; pass < 2; pass++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int i = 1; i <= 3; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(i, cursor.getRecord().getInt(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(List.of("open1", "open2", "open9", "1:1", "1:2", "2:3",
                                "end1", "end2", "end9"), probe.events);
                        probe.events.clear();
                    }
                    probe.failOnOpen = 2;
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            cursor.hasNext();
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "branch init 2");
                    Assert.assertEquals(List.of("open1", "open2", "end1", "end2"), probe.events);
                    probe.events.clear();
                }
                Assert.assertEquals(List.of("close1", "close2", "close9"), probe.events);
            }
        });
    }

    private static void assertTimes(SqlCompiler compiler, SqlExecutionContext context, String predicate, long... expected) throws SqlException {
        final String sql = "select ts from pairs where " + predicate;
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            for (long time : expected) {
                Assert.assertTrue(predicate, cursor.hasNext());
                Assert.assertEquals(predicate, time, cursor.getRecord().getTimestamp(0));
            }
            Assert.assertFalse(predicate, cursor.hasNext());
        }
    }

    private static CairoEngine probeEngine(FunctionFactory... probes) throws IOException {
        return probeEngine(new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), probes);
    }

    private static CairoEngine probeEngine(CairoConfiguration configuration, FunctionFactory... probes) {
        return new CairoEngine(configuration) {
            @Override
            public Iterable<FunctionFactory> getFunctionFactories() {
                final ArrayList<FunctionFactory> factories = new ArrayList<>();
                factories.addAll(List.of(probes));
                super.getFunctionFactories().forEach(factories::add);
                return factories;
            }
        };
    }

    private static final class BranchProbe implements BatchKernelFactory<FixedWidthKernel> {
        private final List<String> events = new ArrayList<>();
        private int failOnOpen;

        @Override
        public FixedWidthKernel compileValue(BatchExpressionCompiler compiler, OutputSchema input, int position,
                                             ReadOnlyObjList<BoundExpression> arguments, boolean negated) throws SqlException {
            final long branch = ((ConstantExpression) arguments.getQuick(0)).getLongValue();
            final FixedWidthKernel value = compiler.value(arguments.getQuick(1), input);
            class State implements FixedWidthKernel, BatchKernel.State {
                @Override
                public void close() {
                    events.add("close" + branch);
                }

                @Override
                public void cursorClosed() {
                    events.add("end" + branch);
                }

                @Override
                public long get(int row) {
                    return observe(branch, (int) value.get(row));
                }

                @Override
                public void open(SymbolTableSource symbols, SqlExecutionContext context) {
                    events.add("open" + branch);
                    if (branch == failOnOpen) {
                        throw CairoException.nonCritical().put("branch init ").put(branch);
                    }
                }
            }
            return new State();
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.INT;
        }

        @Override
        public String getSignature() {
            return "branch_probe(iI)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
            final int branch = args.getQuick(0).getInt(null);
            final Function value = args.getQuick(1);
            class Scalar extends IntFunction implements UnaryFunction {
                @Override
                public Function getArg() {
                    return value;
                }

                @Override
                public int getInt(Record record) {
                    return observe(branch, value.getInt(record));
                }
            }
            return new Scalar();
        }

        private int observe(long branch, int value) {
            if (branch == 8 && value == 3) {
                throw CairoException.nonCritical().put("invalid value 3");
            }
            if (branch == 9) {
                throw new AssertionError("unselected branch evaluated");
            }
            events.add(branch + ":" + value);
            return value;
        }

        private List<String> reads() {
            return events.stream().filter(e -> e.indexOf(':') >= 0).toList();
        }
    }

    private static final class MarkedLower extends LowerFunctionFactory implements BatchKernelFactory<TextKernel> {
        private final AtomicInteger kernelReads = new AtomicInteger();
        private final AtomicInteger scalarReads = new AtomicInteger();

        @Override
        public TextKernel compileValue(BatchExpressionCompiler compiler, OutputSchema input, int position,
                                       ReadOnlyObjList<BoundExpression> arguments, boolean negated) throws SqlException {
            final TextKernel value = compiler.text(arguments.getQuick(0), input);
            return new Utf8Result() {
                @Override
                public Utf8Sequence varchar(int row, boolean secondary) {
                    kernelReads.incrementAndGet();
                    return mark(value.string(row, secondary));
                }
            };
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.VARCHAR;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList positions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            final Function value = args.getQuick(0);
            class Scalar extends VarcharFunction implements UnaryFunction {
                @Override
                public Function getArg() {
                    return value;
                }

                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    scalarReads.incrementAndGet();
                    return mark(value.getStrA(rec));
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    scalarReads.incrementAndGet();
                    return mark(value.getStrB(rec));
                }
            }
            return new Scalar();
        }

        private Utf8Sequence mark(CharSequence text) {
            return text == null ? null : new Utf8String("!" + text);
        }
    }

    private static final class Nand implements BatchKernelFactory<FixedWidthKernel> {
        @Override
        public FixedWidthKernel compileValue(BatchExpressionCompiler compiler, OutputSchema input, int position,
                                             ReadOnlyObjList<BoundExpression> arguments, boolean negated) throws SqlException {
            final FixedWidthKernel left = compiler.value(arguments.getQuick(0), input);
            final FixedWidthKernel right = compiler.value(arguments.getQuick(1), input);
            return row -> left.get(row) != 0 && right.get(row) != 0 ? 0 : 1;
        }

        @Override
        public String getSignature() {
            return "and(TT)";
        }

        @Override
        public boolean isBoolean() {
            return true;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
            return new AbstractEqBinaryFunction(args.getQuick(0), args.getQuick(1)) {
                @Override
                public boolean getBool(Record record) {
                    return !(getLeft().getBool(record) && getRight().getBool(record));
                }
            };
        }
    }

    private static final class TruePredicate implements BatchKernelFactory<FixedWidthKernel> {
        private final AtomicInteger reads = new AtomicInteger();
        private final String signature;

        private TruePredicate(String signature) {
            this.signature = signature;
        }

        @Override
        public FixedWidthKernel compileValue(BatchExpressionCompiler compiler, OutputSchema input, int position,
                                             ReadOnlyObjList<BoundExpression> arguments, boolean negated) {
            return row -> {
                reads.incrementAndGet();
                return negated ? 0 : 1;
            };
        }

        @Override
        public String getSignature() {
            return signature;
        }

        @Override
        public boolean isBoolean() {
            return true;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
            return new AbstractEqBinaryFunction(args.getQuick(0), args.getQuick(1)) {
                @Override
                public boolean getBool(Record rec) {
                    return !negated;
                }
            };
        }
    }

    private static final class ParityComparison implements BatchKernelFactory<FixedWidthKernel> {
        private final boolean equality;
        private final AtomicInteger filterBatches;
        private final AtomicInteger projectionBatches;
        private final AtomicInteger recordReads;
        private final AtomicInteger selectedRows;

        private ParityComparison(boolean equality, AtomicInteger recordReads, AtomicInteger filterBatches, AtomicInteger projectionBatches, AtomicInteger selectedRows) {
            this.selectedRows = selectedRows;
            this.filterBatches = filterBatches;
            this.projectionBatches = projectionBatches;
            this.equality = equality;
            this.recordReads = recordReads;
        }

        @Override
        public boolean canReadAhead() {
            return true;
        }

        @Override
        public FixedWidthKernel compileValue(BatchExpressionCompiler compiler, OutputSchema input, int position, ReadOnlyObjList<BoundExpression> arguments, boolean negated) throws SqlException {
            final FixedWidthKernel lhs = compiler.value(arguments.getQuick(0), input);
            final FixedWidthKernel rhs = compiler.value(arguments.getQuick(1), input);
            return new FixedWidthKernel() {
                @Override
                public void filterSelected(DirectIntList rows, long from) {
                    selectedRows.addAndGet((int) (rows.size() - from));
                    FixedWidthKernel.super.filterSelected(rows, from);
                }

                @Override
                public long get(int row) {
                    return matches((int) lhs.get(row), (int) rhs.get(row), negated) ? 1 : 0;
                }

                @Override
                public void select(int count, DirectIntList matches) {
                    filterBatches.incrementAndGet();
                    FixedWidthKernel.super.select(count, matches);
                }

                @Override
                public void writeFixed(int type, int count, long output) {
                    Assert.assertEquals(ColumnType.BOOLEAN, type);
                    projectionBatches.incrementAndGet();
                    FixedWidthKernel.super.writeFixed(type, count, output);
                }
            };
        }

        @Override
        public String getSignature() {
            return equality ? "=(II)" : "<(II)";
        }

        @Override
        public boolean isBoolean() {
            return true;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            return new AbstractEqBinaryFunction(args.getQuick(0), args.getQuick(1)) {
                @Override
                public boolean getBool(Record rec) {
                    recordReads.incrementAndGet();
                    return matches(left.getInt(rec), right.getInt(rec), negated);
                }
            };
        }

        private boolean matches(int left, int right, boolean negated) {
            if (left == Numbers.INT_NULL || right == Numbers.INT_NULL) {
                return equality ? negated != (left == right) : negated && left == right;
            }
            return negated != (equality ? (left & 1) == (right & 1) : (left & 1) < (right & 1));
        }
    }
}
