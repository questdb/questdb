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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionFlags;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.TreeSet;

public class FunctionBinderCallTest extends AbstractCairoTest {
    private static final int CONSTNESS = BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT;
    // the constness and the flags a call takes from its arguments
    private static final int FLAGS = CONSTNESS | BoundExpression.NON_DETERMINISTIC | BoundExpression.RANDOM
            | BoundExpression.NO_RANDOM_ACCESS | BoundExpression.NO_PARALLELISM;

    @Test
    public void testAggregateCallsMatchSqlText() throws Exception {
        assertEquivalent(
                "sum(i)",
                "sum(l)",
                "sum(b)",
                "sum(sh)",
                "count(i)",
                "count(b)",
                "count()"
        );
    }

    @Test
    public void testArithmeticOverAggregateOutputsMatchesSqlText() throws Exception {
        assertEquivalent(
                "s * 3",
                "s * 3_000_000_000",
                "s * 2.5",
                "s + c * 3",
                "s - c * 3",
                "s + c * -3",
                "d + 2",
                "2 * 3"
        );
    }

    @Test
    public void testSubstitutionDerivesConstnessFromArguments() throws Exception {
        // A substitution of a constant for the column a scalar call reads makes the call constant, and of a bind
        // variable runtime constant, as the function built from it reports; a call that still reads a column, or is
        // random in itself, stays what it was.
        assertMemoryLeak(() -> {
            final OutputSchema input = new OutputSchema().add(20, "s", ColumnType.STRING, true).add(21, "i", ColumnType.INT, true);
            bindVariableService.clear();
            bindVariableService.setStr("b", "2024-01-02T00:00:00.000001Z");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final BoundExpressionRewriter rewriter = binder.getRewriter();
                final BoundExpression text = bindViaApi(binder, compiler.parseExpression("'2024-01-02T00:00:00.000001Z'"), input);
                final BoundExpression shift = bindViaApi(binder, compiler.parseExpression("dateadd('s', 0, s)"), input);
                Assert.assertEquals(0, shift.getFunctionFlags() & CONSTNESS);
                assertConstness(binder, rewriter.substituteColumnChecked(shift, 20, text), input, BoundExpression.CONSTANT);
                assertConstness(binder, rewriter.substituteColumnChecked(shift, 20, bindViaApi(binder, compiler.parseExpression(":b"), input)), input,
                        BoundExpression.RUNTIME_CONSTANT);
                final BoundExpression sum = bindViaApi(binder, compiler.parseExpression("i + length(s)"), input);
                assertConstness(binder, rewriter.substituteColumnChecked(sum, 20, text), input, 0);

                FunctionFactoryDescriptor random = null;
                final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList("rnd_int");
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    if ("rnd_int(iii)".equals(overloads.getQuick(i).getFactory().getSignature())) {
                        random = overloads.getQuick(i);
                    }
                }
                Assert.assertNotNull(random);
                final ObjList<BoundExpression> arguments = new ObjList<>();
                arguments.add(bindViaApi(binder, compiler.parseExpression("i"), input));
                arguments.add(bindViaApi(binder, compiler.parseExpression("10"), input));
                arguments.add(bindViaApi(binder, compiler.parseExpression("0"), input));
                final IntList positions = new IntList();
                positions.add(0);
                positions.add(0);
                positions.add(0);
                final int randomFlags = BoundExpression.RANDOM | BoundExpression.NON_DETERMINISTIC;
                final FunctionExpression call = new FunctionExpression().of(random, arguments, positions, ColumnType.INT, randomFlags, 0);
                final BoundExpression substituted = rewriter.substituteColumnChecked(call, 21, bindViaApi(binder, compiler.parseExpression("1"), input));
                Assert.assertEquals(randomFlags, substituted.getFunctionFlags() & (CONSTNESS | randomFlags));
                // the factory declares a random call neither constant nor runtime constant over constants, whatever flags
                // the call holds
                Assert.assertEquals(FunctionFactory.Constness.ROW, random.getFactory().getConstness());
                final FunctionExpression unflagged = new FunctionExpression().of(random, arguments, positions, ColumnType.INT, 0, 0);
                Assert.assertEquals(0, rewriter.substituteColumnChecked(unflagged, 21, bindViaApi(binder, compiler.parseExpression("1"), input))
                        .getFunctionFlags() & CONSTNESS);
                // today(tz) is runtime constant over a constant zone, as its factory declares
                final BoundExpression today = bindViaApi(binder, compiler.parseExpression("today(s)"), input);
                Assert.assertEquals(0, today.getFunctionFlags() & CONSTNESS);
                assertConstness(binder, rewriter.substituteColumnChecked(today, 20, bindViaApi(binder, compiler.parseExpression("'UTC'"), input)), input,
                        BoundExpression.RUNTIME_CONSTANT);
            }
        });
    }

    @Test
    public void testConstnessDeclarationsFollowArguments() throws Exception {
        // a call constant over constants and runtime constant over runtime constants, unless its factory declares it
        // constant, runtime constant or of the row; plan paranoia rejects a function more or less constant than its
        // factory declares
        assertMemoryLeak(() -> {
            final int c = BoundExpression.CONSTANT;
            final int r = BoundExpression.RUNTIME_CONSTANT;
            Assert.assertEquals(c, FunctionFactory.Constness.ARGUMENTS.flagsOf(true, true));
            Assert.assertEquals(r, FunctionFactory.Constness.ARGUMENTS.flagsOf(false, true));
            Assert.assertEquals(0, FunctionFactory.Constness.ARGUMENTS.flagsOf(false, false));
            Assert.assertEquals(r, FunctionFactory.Constness.RUNTIME_CONSTANT.flagsOf(true, true));
            Assert.assertEquals(r, FunctionFactory.Constness.RUNTIME_CONSTANT.flagsOf(false, true));
            Assert.assertEquals(0, FunctionFactory.Constness.RUNTIME_CONSTANT.flagsOf(false, false));
            Assert.assertEquals(0, FunctionFactory.Constness.ROW.flagsOf(true, true));
            Assert.assertEquals(c, FunctionFactory.Constness.CONSTANT.flagsOf(false, false));
            final String[][] declarations = {
                    {"+", "ARGUMENTS"}, {"now", "RUNTIME_CONSTANT"}, {"today", "RUNTIME_CONSTANT"}, {"tomorrow", "RUNTIME_CONSTANT"},
                    {"yesterday", "RUNTIME_CONSTANT"}, {"interval", "ARGUMENTS"}, {"systimestamp", "ROW"}, {"sysdate", "ROW"},
                    {"timestamp_sequence", "ROW"}, {"test_fault", "ROW"}, {"cancel_query", "ROW"}, {"alloc", "ROW"}, {"timestamp_shuffle", "ROW"},
                    {"wait_wal_table", "RUNTIME_CONSTANT"}, {"json_extract", "RUNTIME_CONSTANT"},
                    {"test_close_counter", "RUNTIME_CONSTANT"}, {"test_rt_const_ts_counter", "RUNTIME_CONSTANT"},
                    {"alloc_ts", "RUNTIME_CONSTANT"}, {"typeOf", "CONSTANT"}, {"version", "CONSTANT"}, {"current_setting", "CONSTANT"}
            };
            for (String[] declaration : declarations) {
                final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList(declaration[0]);
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    Assert.assertEquals(declaration[0], declaration[1], overloads.getQuick(i).getFactory().getConstness().name());
                }
            }
            // every random function is of the row
            final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = engine.getFunctionFactoryCache().getFactories();
            final ObjList<CharSequence> names = factories.keys();
            int randomCount = 0;
            for (int i = 0, n = names.size(); i < n; i++) {
                if (Chars.startsWith(names.getQuick(i), "rnd_")) {
                    final ObjList<FunctionFactoryDescriptor> overloads = factories.get(names.getQuick(i));
                    for (int k = 0, m = overloads.size(); k < m; k++) {
                        Assert.assertEquals(names.getQuick(i).toString(), FunctionFactory.Constness.ROW, overloads.getQuick(k).getFactory().getConstness());
                        randomCount++;
                    }
                }
            }
            Assert.assertTrue(randomCount > 40);
            final OutputSchema input = new OutputSchema().add(21, "i", ColumnType.INT, true);
            final FunctionFactoryDescriptor overclaiming = new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public String getSignature() {
                    return "overclaiming(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration,
                                            SqlExecutionContext sqlExecutionContext) {
                    return new IntFunction() {
                        @Override
                        public int getInt(Record rec) {
                            return 0;
                        }
                    };
                }
            });
            // a factory of the row that folds its call to a constant claims less than it builds
            final FunctionFactoryDescriptor underclaiming = new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ROW;
                }

                @Override
                public String getSignature() {
                    return "underclaiming(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration,
                                            SqlExecutionContext sqlExecutionContext) {
                    return IntConstant.newInstance(1);
                }
            });
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final ObjList<BoundExpression> arguments = new ObjList<>();
                arguments.add(ConstantExpression.FACTORY.newInstance().ofInt(1, 0));
                final IntList positions = new IntList();
                positions.add(0);
                final FunctionExpression call = new FunctionExpression().of(overclaiming, arguments, positions, ColumnType.INT, 0, 0);
                try {
                    binder.instantiate(call, input, sqlExecutionContext).close();
                    Assert.fail();
                } catch (IllegalStateException e) {
                    TestUtils.assertContains(e.getMessage(), "declared constness differs from the built function: overclaiming(I)");
                }
                final FunctionExpression folded = new FunctionExpression().of(underclaiming, arguments, positions, ColumnType.INT,
                        BoundExpression.CONSTANT, 0);
                try {
                    binder.instantiate(folded, input, sqlExecutionContext).close();
                    Assert.fail();
                } catch (IllegalStateException e) {
                    TestUtils.assertContains(e.getMessage(), "declared constness differs from the built function: underclaiming(I)");
                }
            }
        });
    }

    @Test
    public void testEveryFactoryBuildsItsDeclaredConstness() throws Exception {
        // every scalar overload the engine registers, the test factories included, see FunctionConstnessAudit
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Sample cursor arguments for touch(C) require a legacy PageFrameCursor factory
            final FunctionConstnessAudit.Result[] resultHolder = new FunctionConstnessAudit.Result[1];
            withQueryEngine(QueryEngine.LEGACY, () -> resultHolder[0] = FunctionConstnessAudit.audit(
                    engine.getFunctionFactoryCache(), configuration, sqlExecutionContext, FunctionConstnessAudit.UNBUILDABLE));
            final FunctionConstnessAudit.Result result = resultHolder[0];
            TestUtils.assertEquals("", result.failures);
            Assert.assertTrue(result.constantCount > 800);
            Assert.assertTrue(result.runtimeConstantCount > 500);
            Assert.assertTrue(result.cursorCount > 500);
        });
    }

    @Test
    public void testFilterPushedThroughProjectionKeepsCallConstness() throws Exception {
        // A filter crossing a computed projection rebuilds every call it reads over the projected expressions; a call
        // whose arguments keep their constness, a call without arguments included, keeps its own: test_fault() reads
        // no argument, yet is no constant, and a constant predicate would have been folded.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, '2024-01-01'), (2, '2024-01-02'), (2, '2024-01-03')");
            assertQuery("SELECT v FROM (SELECT v, v + 1 w FROM t) WHERE test_fault()")
                    .noLeakCheck()
                    .returns("""
                            v
                            1
                            2
                            2
                            """);
            assertQuery("SELECT v, w FROM (SELECT v, v + 1 w, ts FROM t) WHERE test_fault() LATEST ON ts PARTITION BY v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tw
                            1\t2
                            2\t3
                            """);
            assertQuery("SELECT v, w FROM (SELECT v, v + 1 w, ts FROM t) WHERE test_fault() AND w > 2 LATEST ON ts PARTITION BY v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tw
                            2\t3
                            """);
        });
    }

    @Test
    public void testBoundCallInstantiatesForAnotherLayout() throws Exception {
        assertMemoryLeak(() -> {
            final OutputSchema reordered = new OutputSchema().add(11, "c", ColumnType.LONG, true)
                    .add(10, "s", ColumnType.LONG, true);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final OutputSchema input = input();
                final BoundExpression expression = bindViaApi(binder, compiler.parseExpression("s + c * 3"), input);
                try (Function function = binder.instantiate(expression, reordered, sqlExecutionContext)) {
                    binder.clear();
                    final Record record = new Record() {
                        @Override
                        public long getLong(int columnIndex) {
                            return columnIndex == 0 ? 5 : 100;
                        }
                    };
                    Assert.assertEquals(115, function.getLong(record));
                }
            }
        });
    }

    @Test
    public void testCastsAndTemporalComparisonsMatchSqlText() throws Exception {
        assertEquivalent(
                "i::int",
                "b + d",
                "ts BETWEEN '2024-01-01' AND '2024-01-02'",
                "ts = '2024-01-01T00:00:00.000000001'",
                "dateadd('d', 1, '2024-01-01')",
                "i IN (1, 2, 3)",
                "str IN ('a', 'b')"
        );
    }

    @Test
    public void testDecimalCastUsesFloatLiteralSpelling() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final OutputSchema input = input();
                final ExpressionNode node = compiler.parseExpression("0.1::decimal(5,2)");
                final BoundExpression expected = binder.bind(node, input, null, sqlExecutionContext);
                final ObjList<BoundExpression> args = new ObjList<>();
                args.add(binder.bind(node.lhs, input, null, sqlExecutionContext));
                args.add(new TypeExpression().of(ColumnType.getDecimalType(5, 2), node.rhs.position));
                assertSameBinding(expected, binder.bindCall(node.token, node.position, args, input, sqlExecutionContext));
                Assert.assertTrue(expected instanceof ConstantExpression);
                Assert.assertEquals(10, ((ConstantExpression) expected).getLongValue());
            }
        });
    }

    @Test
    public void testErrorsMatchSqlText() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final OutputSchema input = input();
                final String[] texts = {"bo * 3", "sum(bo)", "nosuch(i)", "s + count(i)", "ts = 'bad'", "ts BETWEEN 'bad' AND '2024-01-01'", "dateadd('d', 1, 'bad')"};
                final String[] messages = {
                        "there is no matching operator `*` with the argument types: BOOLEAN * INT",
                        "there is no matching function `sum` with the argument types: (BOOLEAN)",
                        "unknown function name: nosuch(INT)",
                        "Aggregate function cannot be passed as an argument",
                        "invalid timestamp",
                        "Invalid date",
                        "Invalid date [str=bad]"
                };
                final int[] positions = {3, 0, 0, 4, 5, 11, 16};
                for (int i = 0; i < texts.length; i++) {
                    final ExpressionNode node = compiler.parseExpression(texts[i]);
                    final SqlException expected = bindingError(binder, node, input, false);
                    final SqlException actual = bindingError(binder, node, input, true);
                    TestUtils.assertContains(expected.getFlyweightMessage(), messages[i]);
                    TestUtils.assertEquals(expected.getFlyweightMessage(), actual.getFlyweightMessage());
                    Assert.assertEquals(positions[i], expected.getPosition());
                    Assert.assertEquals(expected.getPosition(), actual.getPosition());
                    binder.clear();
                }
            }
        });
    }

    @Test
    public void testFilterComparisonErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        aboolean BOOLEAN, along LONG, anint INT, ageolong GEOHASH(12c), auuid UUID, ts TIMESTAMP, ts_ns TIMESTAMP_NS
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            assertException(
                    "SELECT * FROM t WHERE aboolean = 0",
                    31,
                    "there is no matching operator `=` with the argument types: BOOLEAN = INT"
            );
            assertException(
                    "SELECT * FROM t WHERE along = true",
                    28,
                    "there is no matching operator `=` with the argument types: LONG = BOOLEAN"
            );
            assertException(
                    "SELECT * FROM t WHERE ageolong = 0",
                    31,
                    "there is no matching operator `=` with the argument types: GEOHASH(12c) = INT"
            );
            assertException(
                    "SELECT * FROM t WHERE auuid = anint",
                    28,
                    "there is no matching operator `=` with the argument types: UUID = INT"
            );
            assertException("SELECT * FROM t WHERE along = 0x123", 30, "invalid constant: 0x123");
            assertException("SELECT * FROM t WHERE ts = ''", 27, "invalid timestamp");
            assertException("SELECT * FROM t WHERE ts_ns = ''", 30, "invalid timestamp");
        });
    }

    @Test
    public void testNullComparisonsMatchSqlText() throws Exception {
        assertEquivalent(
                "l != null",
                "i != null",
                "d != null",
                "ts != null",
                "str != null",
                "sym != null",
                "ts > '2024-01-01'"
        );
    }

    @Test
    public void testConstantFactoriesDeclareTheyIgnoreArguments() throws Exception {
        // a scalar function constant whatever its arguments takes no flag from them; unless it reads the type or the
        // constant value of an argument, it ignores its arguments and declares so
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            final String[][] readers = {
                    {"typeOf(V)", "reads the type of its argument"},
                    {"cast(oV)", "reads the type it casts NULL to"},
                    {"current_setting(s)", "reads the setting its constant argument names"}
            };
            final StringSink failures = new StringSink();
            final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = engine.getFunctionFactoryCache().getFactories();
            final ObjList<CharSequence> names = factories.keys();
            final TreeSet<String> ignoring = new TreeSet<>();
            final TreeSet<String> reading = new TreeSet<>();
            for (int i = 0, n = names.size(); i < n; i++) {
                final ObjList<FunctionFactoryDescriptor> overloads = factories.get(names.getQuick(i));
                for (int k = 0, m = overloads.size(); k < m; k++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                    final FunctionFactory factory = overload.getFactory();
                    if (factory.isGroupBy() || factory.isWindow() || factory.isCursor() || overload.getSigArgCount() == 0
                            || factory.getConstness() != FunctionFactory.Constness.CONSTANT) {
                        continue;
                    }
                    boolean isReader = false;
                    for (String[] reader : readers) {
                        isReader |= reader[0].equals(factory.getSignature());
                    }
                    (isReader ? reading : ignoring).add(factory.getSignature());
                    if (factory.isArgumentIgnoring() == isReader) {
                        failures.put(factory.getSignature())
                                .put(isReader ? " reads its arguments but declares" : " ignores its arguments but does not declare")
                                .put(" isArgumentIgnoring()\n");
                    }
                }
            }
            TestUtils.assertEquals("", failures);
            Assert.assertEquals("[cast(oV), current_setting(s), typeOf(V)]", reading.toString());
            Assert.assertEquals(
                    "[VARCHAR(I), cast(Sq), current_schemas(T), format_type(II), pg_catalog.age(L), pg_catalog.current_schemas(T), "
                            + "pg_catalog.pg_get_expr(SI), pg_catalog.pg_get_expr(SIT), pg_catalog.pg_get_partkeydef(I), "
                            + "pg_catalog.pg_get_userbyid(I), pg_catalog.pg_table_is_visible(I), pg_get_expr(SI), pg_get_expr(SIT), "
                            + "pg_get_partkeydef(I)]",
                    ignoring.toString()
            );
        });
    }

    @Test
    public void testSymbolsAloneLeaveACallParallelInBatch() throws Exception {
        // legacy's function of a SYMBOL has a dictionary of its own, which keeps it and what reads it on one thread; the
        // drivers of the batch engine share the dictionary, so that only what an aggregate itself asks for keeps it there
        assertMemoryLeak(() -> {
            final OutputSchema input = new OutputSchema()
                    .add(20, "s", ColumnType.STRING, true)
                    .add(21, "d", ColumnType.DOUBLE, true);
            final int symbol = BoundExpression.NO_PARALLELISM;
            final int serial = symbol | BoundExpression.SERIAL;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final Object[][] calls = {
                        {"upper(s)", 0}, {"s::SYMBOL", symbol}, {"s::SYMBOL::INT", symbol}, {"length(s::SYMBOL) + 1", symbol},
                        {"CASE WHEN s::SYMBOL = 'a' THEN 1 ELSE 2 END", symbol}
                };
                for (Object[] call : calls) {
                    final String text = (String) call[0];
                    Assert.assertEquals(text, call[1], binder.bind(compiler.parseExpression(text), input, null, sqlExecutionContext).getFunctionFlags() & serial);
                    binder.clear();
                }
                final Object[][] aggregates = {
                        {"sum(d)", 0}, {"sum(s::SYMBOL::DOUBLE)", symbol}, {"count_distinct(s::SYMBOL)", symbol}, {"count(s::SYMBOL)", symbol},
                        {"string_agg(s, ',')", serial}, {"string_agg(s::SYMBOL::STRING, ',')", serial}
                };
                for (Object[] aggregate : aggregates) {
                    final String text = (String) aggregate[0];
                    Assert.assertEquals(text, aggregate[1],
                            binder.bindAggregate(compiler.parseExpression(text), input, null, sqlExecutionContext).getFunctionFlags() & serial);
                    binder.clear();
                }
            }
        });
    }

    @Test
    public void testSwitchTakesNoFlagFromDiscardedBranches() throws Exception {
        // the branch of a WHEN constant no key value equals, and the ELSE a BOOLEAN key with both branches leaves
        // nothing to match, decide neither the constness of the switch nor a flag it takes from its arguments, as the
        // switch built holds no such branch; a rewrite of the call keeps it so
        assertMemoryLeak(() -> {
            final OutputSchema input = new OutputSchema()
                    .add(20, "bo", ColumnType.BOOLEAN, true)
                    .add(21, "i", ColumnType.INT, true)
                    .add(22, "b", ColumnType.BYTE, true)
                    .add(23, "s", ColumnType.STRING, true)
                    .add(24, "l", ColumnType.LONG, true)
                    .add(25, "sh", ColumnType.SHORT, true)
                    .add(26, "u", ColumnType.UUID, true);
            bindVariableService.clear();
            bindVariableService.setBoolean("p", true);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final int random = binder.bind(compiler.parseExpression("rnd_int()"), input, null, sqlExecutionContext).getFunctionFlags() & FLAGS;
                Assert.assertEquals(BoundExpression.RANDOM | BoundExpression.NON_DETERMINISTIC, random & (BoundExpression.RANDOM | BoundExpression.NON_DETERMINISTIC));
                final int serial = binder.bind(compiler.parseExpression("s::SYMBOL::INT"), input, null, sqlExecutionContext).getFunctionFlags() & FLAGS;
                Assert.assertEquals(BoundExpression.NO_PARALLELISM, serial & BoundExpression.NO_PARALLELISM);
                final int parameter = BoundExpression.RUNTIME_CONSTANT | BoundExpression.NON_DETERMINISTIC;
                final Object[][] cases = {
                        {"CASE :p WHEN true THEN 1 WHEN false THEN 2 ELSE i END", parameter},
                        {"CASE :p WHEN false THEN 2 WHEN true THEN 1 ELSE rnd_int() END", parameter},
                        {"CASE bo WHEN true THEN 1 WHEN false THEN 2 ELSE rnd_int() END", 0},
                        {"CASE bo WHEN true THEN 'a'::SYMBOL WHEN false THEN 'b'::SYMBOL ELSE s::SYMBOL END", 0},
                        {"CASE b WHEN 1000 THEN rnd_int() ELSE 1 END", 0},
                        {"CASE b WHEN NULL THEN rnd_int() ELSE 1 END", 0},
                        {"CASE b WHEN -129 THEN rnd_int() ELSE 1 END", 0},
                        {"CASE sh WHEN NULL THEN rnd_int() ELSE 1 END", 0},
                        {"CASE sh WHEN -40_000 THEN rnd_int() ELSE 1 END", 0},
                        {"CASE sh WHEN 40_000 THEN rnd_int() ELSE 1 END", 0},
                        {"CASE bo WHEN NULL THEN rnd_int() ELSE 1 END", 0},
                        {"CASE i WHEN 3_000_000_000L THEN rnd_int() ELSE 1 END", 0},
                        {"CASE i WHEN -2_147_483_648L THEN rnd_int() ELSE 1 END", 0},
                        {"CASE i WHEN 3_000_000_000L THEN s::SYMBOL::INT WHEN 2 THEN rnd_int() ELSE 1 END", random},
                        // the switch keeps a branch a key value can match, the NULL of an INT or LONG key included,
                        // every branch of a NULL operand, of a key type it looks up no key for and of a switch that
                        // compares a WHEN constant with =, and the ELSE of a BOOLEAN key with one branch
                        {"CASE b WHEN 1 THEN rnd_int() ELSE 1 END", random},
                        {"CASE sh WHEN -32_768 THEN rnd_int() ELSE 1 END", random},
                        {"CASE i WHEN NULL THEN rnd_int() ELSE 1 END", random},
                        {"CASE l WHEN NULL THEN rnd_int() ELSE 1 END", random},
                        {"CASE u WHEN '11111111-1111-1111-1111-111111111111' THEN rnd_int() ELSE 1 END", random},
                        {"CASE bo WHEN true THEN 1 ELSE rnd_int() END", random},
                        {"CASE i WHEN 1.5 THEN 2 WHEN 3_000_000_000L THEN rnd_int() ELSE 1 END", random},
                        {"CASE NULL WHEN 1 THEN rnd_int() ELSE 2 END", random},
                        {"CASE b WHEN 1000 THEN 2 ELSE s::SYMBOL::INT END", serial},
                        {"CASE true WHEN true THEN 7 WHEN false THEN i ELSE rnd_int() END", 0}
                };
                for (Object[] c : cases) {
                    final String text = (String) c[0];
                    assertFlags(binder, text, binder.bind(compiler.parseExpression(text), input, null, sqlExecutionContext), input, (int) c[1]);
                    binder.clear();
                }
                // a constant key and the branches it can reach fold the switch
                for (String text : new String[]{"CASE 1::BYTE WHEN 1000 THEN i ELSE 7 END", "CASE true WHEN NULL THEN i ELSE 7 END"}) {
                    final BoundExpression folded = binder.bind(compiler.parseExpression(text), input, null, sqlExecutionContext);
                    Assert.assertTrue(text, folded instanceof ConstantExpression);
                    Assert.assertEquals(text, 7, ((ConstantExpression) folded).getIntValue());
                    binder.clear();
                }
                final BoundExpressionRewriter rewriter = binder.getRewriter();
                final BoundExpression unreachableElse = binder.bind(compiler.parseExpression("CASE bo WHEN true THEN 1 WHEN false THEN 2 ELSE i END"),
                        input, null, sqlExecutionContext);
                assertFlags(binder, "random ELSE", rewriter.substituteColumnChecked(unreachableElse, 21,
                        binder.bind(compiler.parseExpression("rnd_int()"), input, null, sqlExecutionContext)), input, 0);
                assertFlags(binder, "constant key", rewriter.substituteColumnChecked(unreachableElse, 20,
                        binder.bind(compiler.parseExpression("true"), input, null, sqlExecutionContext)), input, BoundExpression.CONSTANT);
                assertFlags(binder, "parameter key", rewriter.substituteColumnChecked(unreachableElse, 20,
                        binder.bind(compiler.parseExpression(":p"), input, null, sqlExecutionContext)), input, parameter);
                final BoundExpression unmatchable = binder.bind(compiler.parseExpression("CASE b WHEN 1000 THEN i ELSE 1 END"),
                        input, null, sqlExecutionContext);
                assertFlags(binder, "random unmatchable branch", rewriter.substituteColumnChecked(unmatchable, 21,
                        binder.bind(compiler.parseExpression("rnd_int()"), input, null, sqlExecutionContext)), input, 0);
                assertFlags(binder, "constant key over an unmatchable branch", rewriter.substituteColumnChecked(unmatchable, 22,
                        binder.bind(compiler.parseExpression("3::BYTE"), input, null, sqlExecutionContext)), input, BoundExpression.CONSTANT);
            }
        });
    }

    @Test
    public void testWindowCallTakesNoFlagFromArguments() throws Exception {
        // the window function stores its value for each row of its window, so the outer call reads the same value on
        // every read whatever its argument: a random, non-deterministic or serial argument gives the window call none of
        // those flags, as the window function built reports none, and the argument records its own requirements;
        // plan paranoia checks the binding against the function built
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, (x % 2)::STRING s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(4)) TIMESTAMP(ts)");
            assertQuery("""
                    SELECT x,
                        count(rnd_int(1, 10, 0)) OVER () random,
                        sum(x + (now() - now())) OVER (ORDER BY ts) non_deterministic,
                        count(s::SYMBOL) OVER (PARTITION BY s) serial,
                        first_value(s::SYMBOL::INT) OVER (ORDER BY ts) serial_value
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\trandom\tnon_deterministic\tserial\tserial_value
                            1\t4\t1.0\t2\t1
                            2\t4\t3.0\t2\t1
                            3\t4\t6.0\t2\t1
                            4\t4\t10.0\t2\t1
                            """);
        });
    }

    @Test
    public void testPercentileAggregatesFlagPercentileArgument() throws Exception {
        // percentile_*() and quantile_*() evaluate their percentile for each result, so one that only one thread can read
        // keeps them on one thread, and they read rows, so no argument makes them constant. approx_percentile() reads its
        // percentile once per execution, so only its own state decides whether it runs in parallel.
        assertMemoryLeak(() -> {
            final OutputSchema input = new OutputSchema()
                    .add(20, "d", ColumnType.DOUBLE, true)
                    .add(21, "l", ColumnType.LONG, true);
            final GenericRecordMetadata metadata = new GenericRecordMetadata()
                    .add(new TableColumnMetadata("d", ColumnType.DOUBLE))
                    .add(new TableColumnMetadata("l", ColumnType.LONG));
            bindVariableService.clear();
            bindVariableService.setDouble("p", 0.5);
            bindVariableService.setStr("s", "0.5");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                for (String name : new String[]{"percentile_cont", "percentile_disc", "quantile_cont", "quantile_disc", "approx_percentile"}) {
                    final boolean isApprox = name.startsWith("approx");
                    for (String value : new String[]{"d", "l", "5.0", "5::LONG", ":p"}) {
                        for (String percentile : new String[]{"0.5", ":p", ":s::SYMBOL::DOUBLE"}) {
                            for (boolean isArray : new boolean[]{false, true}) {
                                final String text = name + '(' + value + ", " + (isArray ? "ARRAY[" + percentile + ", 0.9]" : percentile) + ')';
                                final FunctionExpression expression = binder.bindAggregate(compiler.parseExpression(text), input, null, sqlExecutionContext);
                                final int flags = expression.getFunctionFlags() & FLAGS;
                                final boolean isSerial = isApprox ? isArray || !value.equals("l") && !value.equals("5::LONG") : percentile.startsWith(":s");
                                Assert.assertEquals(text, isSerial, (flags & BoundExpression.NO_PARALLELISM) != 0);
                                if (!isApprox) {
                                    Assert.assertEquals(text, 0, flags & CONSTNESS);
                                }
                                try (Function function = binder.instantiateAggregate(expression, input, metadata, sqlExecutionContext)) {
                                    Assert.assertEquals(text, flags, FunctionFlags.of(function) & FLAGS);
                                }
                                binder.clear();
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testStackedArgumentsMatchSqlText() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final OutputSchema input = input();
                final ObjList<BoundExpression> stack = binder.getCallArguments();
                final String[] texts = {"sum(s)", "s + c * 3", "i IN (1, 2, 3)", "ts BETWEEN '2024-01-01' AND '2024-01-02'", "now()", "2 * 3"};
                for (String text : texts) {
                    final ExpressionNode node = compiler.parseExpression(text);
                    final BoundExpression expected = binder.isGroupBy(node.token)
                            ? binder.bindAggregate(node, input, null, sqlExecutionContext)
                            : binder.bind(node, input, null, sqlExecutionContext);
                    // an argument of an earlier call stays below the arguments of this one
                    stack.add(expected);
                    try {
                        assertSameBinding(expected, bindViaStack(binder, node, input, stack));
                    } catch (AssertionError e) {
                        throw new AssertionError(text, e);
                    }
                    Assert.assertEquals(1, stack.size());
                    Assert.assertSame(expected, stack.getQuick(0));
                    stack.clear();
                    binder.clear();
                }
            }
        });
    }

    private static void assertEquivalent(String... texts) throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final OutputSchema input = input();
                for (String text : texts) {
                    final ExpressionNode node = compiler.parseExpression(text);
                    final BoundExpression expected = binder.isGroupBy(node.token)
                            ? binder.bindAggregate(node, input, null, sqlExecutionContext)
                            : binder.bind(node, input, null, sqlExecutionContext);
                    final BoundExpression actual = bindViaApi(binder, node, input);
                    try {
                        assertSameBinding(expected, actual);
                    } catch (AssertionError e) {
                        throw new AssertionError(text, e);
                    }
                    binder.clear();
                }
            }
        });
    }

    private static void assertSameBinding(BoundExpression expected, BoundExpression actual) {
        Assert.assertSame(expected.getClass(), actual.getClass());
        Assert.assertEquals(ColumnType.nameOf(expected.getDataType()), ColumnType.nameOf(actual.getDataType()));
        Assert.assertEquals(expected.getDataType(), actual.getDataType());
        Assert.assertEquals(expected.getFunctionFlags(), actual.getFunctionFlags());
        Assert.assertEquals(expected.getPosition(), actual.getPosition());
        switch (expected) {
            case FunctionExpression call -> {
                final FunctionExpression other = (FunctionExpression) actual;
                Assert.assertSame(call.getOverload(), other.getOverload());
                Assert.assertEquals(call.isSetOperation(), other.isSetOperation());
                Assert.assertEquals(call.isProjectedOffset(), other.isProjectedOffset());
                Assert.assertEquals(call.getArgumentCount(), other.getArgumentCount());
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    Assert.assertEquals(call.getArgumentPosition(i), other.getArgumentPosition(i));
                    assertSameBinding(call.argumentAt(i), other.argumentAt(i));
                }
            }
            case ConstantExpression constant -> {
                final ConstantExpression other = (ConstantExpression) actual;
                Assert.assertEquals(constant.isLiteral(), other.isLiteral());
                Assert.assertEquals(constant.getLongValue(), other.getLongValue());
                Assert.assertEquals(constant.getDecimalLh(), other.getDecimalLh());
                Assert.assertEquals(constant.getSource() == null, other.getSource() == null);
                if (constant.getSource() != null) {
                    assertSameBinding(constant.getSource(), other.getSource());
                }
            }
            case ColumnExpression column -> {
                final ColumnExpression other = (ColumnExpression) actual;
                Assert.assertEquals(column.getColumnId(), other.getColumnId());
                Assert.assertEquals(column.isDirectReference(), other.isDirectReference());
                Assert.assertEquals(column.isCast(), other.isCast());
            }
            default -> {
            }
        }
    }

    private static void assertFlags(FunctionBindingHarness binder, String text, BoundExpression expression, OutputSchema input, int flags) throws SqlException {
        Assert.assertEquals(text, flags, expression.getFunctionFlags() & FLAGS);
        try (Function function = binder.instantiate(expression, input, sqlExecutionContext)) {
            Assert.assertEquals(text, flags, FunctionFlags.of(function) & FLAGS);
        }
    }

    private static void assertConstness(FunctionBindingHarness binder, BoundExpression expression, OutputSchema input, int constness) throws SqlException {
        Assert.assertEquals(constness, expression.getFunctionFlags() & CONSTNESS);
        try (Function function = binder.instantiate(expression, input, sqlExecutionContext)) {
            Assert.assertEquals(constness, FunctionFlags.of(function) & CONSTNESS);
        }
    }

    private static SqlException bindingError(FunctionBindingHarness binder, ExpressionNode node, OutputSchema input, boolean isViaApi) {
        try {
            if (isViaApi) {
                bindViaApi(binder, node, input);
            } else if (binder.isGroupBy(node.token)) {
                binder.bindAggregate(node, input, null, sqlExecutionContext);
            } else {
                binder.bind(node, input, null, sqlExecutionContext);
            }
            throw new AssertionError("binding error expected: " + node);
        } catch (SqlException e) {
            return e;
        }
    }

    /**
     * Rebuilds the bound tree bottom-up through bindCall(), binding only leaves from SQL text.
     */
    private static BoundExpression bindViaApi(FunctionBindingHarness binder, ExpressionNode node, OutputSchema input) throws SqlException {
        if (node.type != ExpressionNode.FUNCTION && node.type != ExpressionNode.OPERATION
                && node.type != ExpressionNode.SET_OPERATION) {
            return binder.bind(node, input, null, sqlExecutionContext);
        }
        final ObjList<BoundExpression> args = new ObjList<>();
        if (node.paramCount < 3) {
            if (node.paramCount == 2) {
                args.add(bindViaApi(binder, node.lhs, input));
            }
            if (node.paramCount > 0) {
                args.add(bindViaApi(binder, node.rhs, input));
            }
        } else {
            for (int i = node.paramCount - 1; i >= 0; i--) {
                args.add(bindViaApi(binder, node.args.getQuick(i), input));
            }
        }
        return binder.bindCall(node.token, node.position, args, input, sqlExecutionContext);
    }

    /**
     * Rebuilds the bound tree bottom-up as {@link #bindViaApi} does, each call over the arguments it stacks above those
     * of the calls around it in the binder's stack, which the call pops.
     */
    private static BoundExpression bindViaStack(FunctionBindingHarness binder, ExpressionNode node, OutputSchema input, ObjList<BoundExpression> stack)
            throws SqlException {
        if (node.type != ExpressionNode.FUNCTION && node.type != ExpressionNode.OPERATION
                && node.type != ExpressionNode.SET_OPERATION) {
            return binder.bind(node, input, null, sqlExecutionContext);
        }
        final int base = stack.size();
        if (node.paramCount < 3) {
            if (node.paramCount == 2) {
                stack.add(bindViaStack(binder, node.lhs, input, stack));
            }
            if (node.paramCount > 0) {
                stack.add(bindViaStack(binder, node.rhs, input, stack));
            }
        } else {
            for (int i = node.paramCount - 1; i >= 0; i--) {
                stack.add(bindViaStack(binder, node.args.getQuick(i), input, stack));
            }
        }
        return binder.bindCall(node.token, node.position, base, input, sqlExecutionContext);
    }

    private static OutputSchema input() {
        return new OutputSchema()
                .add(1, "i", ColumnType.INT, true)
                .add(2, "l", ColumnType.LONG, true)
                .add(3, "b", ColumnType.BYTE, true)
                .add(4, "sh", ColumnType.SHORT, true)
                .add(10, "s", ColumnType.LONG, true)
                .add(11, "c", ColumnType.LONG, true)
                .add(12, "d", ColumnType.getDecimalType(10, 2), true)
                .add(13, "ts", ColumnType.TIMESTAMP_MICRO, true)
                .add(14, "str", ColumnType.STRING, true)
                .add(15, "bo", ColumnType.BOOLEAN, true)
                .add(16, "sym", ColumnType.SYMBOL, true);
    }

}
