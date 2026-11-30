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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.Decimal64Constant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.functions.constants.Long128Constant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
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
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class FunctionBinderCallTest extends AbstractCairoTest {
    private static final int CONSTNESS = BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT;
    private static final int[][] NO_VARIADIC = {{}};
    // text that the parameters of the registered functions read: a number, a word, a zone, a date, JSON and its path,
    // a table, a format, a unit, an offset, an IPv4 address and subnet, a UUID, an array, a part of a date, a class
    private static final String[] SAMPLE_TEXTS = {
            "1", "a", "UTC", "2024-01-01", "{\"a\":1}", ".a", "tab", "yyyy-MM-dd", "d", "00:00", "1.2.3.4", "1.2.3.0/24",
            "11111111-1111-1111-1111-111111111111", "{1}", "year", "pg_class"
    };
    // {signature, why no sample constants build it}
    private static final String[][] UNBUILDABLE = {
            {"cast(Su)", "no text casts to BINARY: the overload exists to report that"},
            {"test_worker_clone(TD)", "a test arms it on its own thread before it compiles"},
            {"import_files()", "the test configuration sets no copy root"},
            {"glob(s)", "the test configuration sets no copy root"}
    };
    // the variadic tails tried, as column types, the ARRAY one a DOUBLE array, an empty tail last
    private static final int[][] VARIADIC_SAMPLES = {
            {ColumnType.STRING}, {ColumnType.INT}, {ColumnType.DOUBLE}, {ColumnType.ARRAY}, {ColumnType.GEOHASH},
            {ColumnType.STRING, ColumnType.STRING}, {ColumnType.INT, ColumnType.INT}, {ColumnType.STRING, ColumnType.DOUBLE},
            {ColumnType.DOUBLE, ColumnType.DOUBLE, ColumnType.DOUBLE}, {ColumnType.STRING, ColumnType.STRING, ColumnType.STRING}, {}
    };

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
                assertConstness(binder, rewriter.substituteColumn(shift, 20, text), input, BoundExpression.CONSTANT);
                assertConstness(binder, rewriter.substituteColumn(shift, 20, bindViaApi(binder, compiler.parseExpression(":b"), input)), input,
                        BoundExpression.RUNTIME_CONSTANT);
                final BoundExpression sum = bindViaApi(binder, compiler.parseExpression("i + length(s)"), input);
                assertConstness(binder, rewriter.substituteColumn(sum, 20, text), input, 0);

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
                final BoundExpression substituted = rewriter.substituteColumn(call, 21, bindViaApi(binder, compiler.parseExpression("1"), input));
                Assert.assertEquals(randomFlags, substituted.getFunctionFlags() & (CONSTNESS | randomFlags));
                // the factory declares a random call neither constant nor runtime constant over constants, whatever flags
                // the call holds
                Assert.assertEquals(FunctionFactory.Constness.ROW, random.getFactory().getConstness());
                final FunctionExpression unflagged = new FunctionExpression().of(random, arguments, positions, ColumnType.INT, 0, 0);
                Assert.assertEquals(0, rewriter.substituteColumn(unflagged, 21, bindViaApi(binder, compiler.parseExpression("1"), input))
                        .getFunctionFlags() & CONSTNESS);
                // today(tz) is runtime constant over a constant zone, as its factory declares
                final BoundExpression today = bindViaApi(binder, compiler.parseExpression("today(s)"), input);
                Assert.assertEquals(0, today.getFunctionFlags() & CONSTNESS);
                assertConstness(binder, rewriter.substituteColumn(today, 20, bindViaApi(binder, compiler.parseExpression("'UTC'"), input)), input,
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
        // Every scalar function a factory builds is exactly as constant as its declaration says of its arguments, see
        // FunctionFactory#getConstness: plan paranoia checks it on every call, and a rewrite derives the flags of a
        // call from it. The test builds every scalar overload the engine registers, the test factories included, over
        // constants of its parameter types, trying sample values until one builds, and checks the function built; then
        // over bind variables, runtime constants, wherever the bind variable service holds the parameter's type, and
        // checks the function of every overload that builds so. It leaves out what the declaration does not cover:
        // aggregates and window functions, which read rows, a cursor parameter or result, and the overloads UNBUILDABLE
        // lists. The samples try values that decide nothing alone first: a value of a constant parameter that folds a
        // call whatever its other arguments, as text no INT spells folds the = of an INT with it, or an empty IN list,
        // folds it where it binds, before any rewrite reads a declaration. Dev mode builds the functions the test
        // factories build only there.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = engine.getFunctionFactoryCache().getFactories();
            final ObjList<CharSequence> names = factories.keys();
            final StringSink failures = new StringSink();
            final StringSink failure = new StringSink();
            final ObjList<Function> args = new ObjList<>();
            final boolean[] argumentConstness = new boolean[2];
            int checked = 0;
            int checkedRuntime = 0;
            for (int i = 0, n = names.size(); i < n; i++) {
                final ObjList<FunctionFactoryDescriptor> overloads = factories.get(names.getQuick(i));
                for (int k = 0, m = overloads.size(); k < m; k++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                    final FunctionFactory factory = overload.getFactory();
                    final String signature = factory.getSignature();
                    if (factory.isGroupBy() || factory.isWindow() || factory.isCursor() || hasCursorParameter(overload)) {
                        continue;
                    }
                    for (boolean isRuntime : new boolean[]{false, true}) {
                        final Function function = buildOverSamples(overload, isRuntime, args, argumentConstness, failure);
                        try {
                            if (function == null) {
                                if (!isRuntime && !isUnbuildable(signature)) {
                                    failures.put(signature).put(": no sample constants build it, the last failing with ").put(failure).put('\n');
                                }
                                break;
                            }
                            if (!isRuntime && isUnbuildable(signature)) {
                                failures.put(signature).put(": builds, so UNBUILDABLE should not list it\n");
                            }
                            if (ColumnType.isCursor(function.getType())) {
                                break;
                            }
                            if (isRuntime) {
                                if (argumentConstness[0]) {
                                    // no parameter takes a bind variable
                                    break;
                                }
                                checkedRuntime++;
                            } else {
                                checked++;
                            }
                            final int declared = factory.getConstness().flagsOf(argumentConstness[0], argumentConstness[1]);
                            final int built = constnessOf(function);
                            if (built != declared) {
                                failures.put(signature).put(isRuntime ? " over runtime constants" : " over constants").put(": declares ")
                                        .put(factory.getConstness().name()).put(", builds ").put(constnessName(built)).put('\n');
                            }
                        } finally {
                            Misc.free(function);
                            Misc.freeObjList(args);
                            args.clear();
                        }
                    }
                }
            }
            bindVariableService.clear();
            TestUtils.assertEquals("", failures);
            Assert.assertTrue(checked > 800);
            Assert.assertTrue(checkedRuntime > 500);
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

    private static void assertConstness(FunctionBindingHarness binder, BoundExpression expression, OutputSchema input, int constness) throws SqlException {
        Assert.assertEquals(constness, expression.getFunctionFlags() & CONSTNESS);
        try (Function function = binder.instantiate(expression, input, sqlExecutionContext)) {
            Assert.assertEquals(constness, BoundExpression.functionFlags(function) & CONSTNESS);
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

    /**
     * Builds the overload over constants of its parameter types, or, when {@code isRuntime}, over bind variables for
     * every parameter that takes one that is not constant and whose type the bind variable service holds, and
     * constants elsewhere, or returns null when no sample builds
     * it, putting the error of the last sample in {@code failure} and whether every argument is constant, and every one
     * constant or runtime constant, in {@code argumentConstness}. Numbers grow with the position of the parameter, so a range reads low
     * to high, and then fall with it, over arrays of one dimension and then two, and intervals of timestamps and then
     * raw ones; text parameters take every combination of SAMPLE_TEXTS up to the third, and a variadic tail every
     * pattern of VARIADIC_SAMPLES. The caller frees the arguments the last sample left in {@code args}.
     */
    private static Function buildOverSamples(
            FunctionFactoryDescriptor overload,
            boolean isRuntime,
            ObjList<Function> args,
            boolean[] argumentConstness,
            StringSink failure
    ) throws SqlException {
        final int count = overload.getSigArgCount();
        final boolean hasVariadic = hasVariadic(overload);
        // a variadic tail takes the text of the last combination digit
        int textCount = hasVariadic ? 1 : 0;
        for (int a = 0; a < count; a++) {
            if (isText(FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(a)))) {
                textCount++;
            }
        }
        final int digits = Math.min(textCount, 3);
        final int combinations = pow(SAMPLE_TEXTS.length, digits);
        final IntList positions = new IntList();
        for (int[] variadic : hasVariadic ? VARIADIC_SAMPLES : NO_VARIADIC) {
            for (int sample = 0; sample < 8; sample++) {
                final boolean isDescending = (sample & 1) != 0;
                final int arrayDimensions = 1 + (sample >> 1 & 1);
                final int intervalType = (sample & 4) == 0 ? ColumnType.INTERVAL_TIMESTAMP_MICRO : ColumnType.INTERVAL_RAW;
                for (int combination = 0; combination < combinations; combination++) {
                    Misc.freeObjList(args);
                    args.clear();
                    positions.clear();
                    bindVariableService.clear();
                    int textIndex = 0;
                    for (int a = 0; a < count; a++) {
                        final int typeWithFlags = overload.getArgTypeWithFlags(a);
                        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
                        if (tag == ColumnType.VAR_ARG) {
                            final int text = combination / pow(SAMPLE_TEXTS.length, digits - 1) % SAMPLE_TEXTS.length;
                            for (int v = 0; v < variadic.length; v++) {
                                args.add(sampleArgument((short) variadic[v], variadic[v] == ColumnType.ARRAY, a + v, text, arrayDimensions,
                                        intervalType, isRuntime && !FunctionFactoryDescriptor.isConstant(typeWithFlags), args.size()));
                                positions.add(0);
                            }
                            continue;
                        }
                        int text = 0;
                        if (isText(tag)) {
                            text = textIndex < digits ? combination / pow(SAMPLE_TEXTS.length, textIndex) % SAMPLE_TEXTS.length : 0;
                            textIndex++;
                        }
                        args.add(sampleArgument(tag, FunctionFactoryDescriptor.isArray(typeWithFlags), isDescending ? count - a : a, text,
                                arrayDimensions, intervalType, isRuntime && !FunctionFactoryDescriptor.isConstant(typeWithFlags), args.size()));
                        positions.add(0);
                    }
                    argumentConstness[0] = true;
                    argumentConstness[1] = true;
                    for (int a = 0, n = args.size(); a < n; a++) {
                        argumentConstness[0] &= args.getQuick(a).isConstant();
                        argumentConstness[1] &= args.getQuick(a).isConstant() || args.getQuick(a).isRuntimeConstant();
                    }
                    try {
                        return overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
                    } catch (Throwable th) {
                        failure.clear();
                        failure.put(th.getMessage());
                    }
                }
            }
        }
        return null;
    }

    private static String constnessName(int constness) {
        return switch (constness) {
            case BoundExpression.CONSTANT -> "a constant";
            case BoundExpression.RUNTIME_CONSTANT -> "a runtime constant";
            default -> "neither";
        };
    }

    // the constness a function reports, a constant that also reports itself runtime constant being a constant
    private static int constnessOf(Function function) {
        final int flags = BoundExpression.functionFlags(function);
        return (flags & BoundExpression.CONSTANT) != 0 ? BoundExpression.CONSTANT : flags & BoundExpression.RUNTIME_CONSTANT;
    }

    private static boolean hasCursorParameter(FunctionFactoryDescriptor overload) {
        for (int a = 0, c = overload.getSigArgCount(); a < c; a++) {
            final short tag = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(a));
            if (tag == ColumnType.CURSOR || tag == ColumnType.RECORD) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasVariadic(FunctionFactoryDescriptor overload) {
        final int count = overload.getSigArgCount();
        return count > 0 && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(count - 1)) == ColumnType.VAR_ARG;
    }

    private static boolean isText(short tag) {
        return tag == ColumnType.STRING || tag == ColumnType.VARCHAR || tag == ColumnType.SYMBOL || tag == ColumnType.CHAR;
    }

    private static int pow(int base, int exponent) {
        int result = 1;
        for (int i = 0; i < exponent; i++) {
            result *= base;
        }
        return result;
    }

    // a bind variable of the type at the index, when isRuntime and the bind variable service holds the type, holding
    // the value sampleConstant() gives, otherwise that constant
    private static Function sampleArgument(
            short tag,
            boolean isArray,
            int position,
            int text,
            int arrayDimensions,
            int intervalType,
            boolean isRuntime,
            int index
    ) throws SqlException {
        if (isRuntime && !isArray) {
            final String value = SAMPLE_TEXTS[text];
            final int number = position + 1;
            switch (tag) {
                case ColumnType.BOOLEAN -> bindVariableService.setBoolean(index, true);
                case ColumnType.BYTE -> bindVariableService.setByte(index, (byte) number);
                case ColumnType.SHORT -> bindVariableService.setShort(index, (short) number);
                case ColumnType.CHAR -> bindVariableService.setChar(index, value.charAt(0));
                case ColumnType.INT -> bindVariableService.setInt(index, number);
                case ColumnType.LONG -> bindVariableService.setLong(index, number);
                case ColumnType.FLOAT -> bindVariableService.setFloat(index, number);
                case ColumnType.DOUBLE -> bindVariableService.setDouble(index, number);
                case ColumnType.STRING -> bindVariableService.setStr(index, value);
                case ColumnType.VARCHAR -> bindVariableService.setVarchar(index, new Utf8String(value));
                case ColumnType.TIMESTAMP -> bindVariableService.setTimestamp(index, number * 1_000_000L);
                case ColumnType.DATE -> bindVariableService.setDate(index, number * 1_000L);
                case ColumnType.UUID -> bindVariableService.setUuid(index, number, 2);
                case ColumnType.IPv4 -> bindVariableService.setIPv4(index, number);
                case ColumnType.LONG256 -> bindVariableService.setLong256(index, number, 2, 3, 4);
                default -> {
                    return sampleConstant(tag, false, position, text, arrayDimensions, intervalType);
                }
            }
            return bindVariableService.getFunction(index);
        }
        return sampleConstant(tag, isArray, position, text, arrayDimensions, intervalType);
    }

    // a constant of the type, the number growing with the position of its parameter, and text the text sample
    private static Function sampleConstant(short tag, boolean isArray, int position, int text, int arrayDimensions, int intervalType) {
        if (isArray) {
            return arrayDimensions == 1 ? new ArrayConstant(new double[]{1, 2}) : new ArrayConstant(new double[][]{{1, 2}, {3, 4}});
        }
        final String value = SAMPLE_TEXTS[text];
        final int number = position + 1;
        return switch (tag) {
            case ColumnType.BOOLEAN -> BooleanConstant.TRUE;
            case ColumnType.BYTE -> ByteConstant.newInstance((byte) number);
            case ColumnType.SHORT -> ShortConstant.newInstance((short) number);
            case ColumnType.CHAR -> CharConstant.newInstance(value.charAt(0));
            case ColumnType.INT -> IntConstant.newInstance(number);
            case ColumnType.LONG -> LongConstant.newInstance(number);
            case ColumnType.FLOAT -> FloatConstant.newInstance(number);
            case ColumnType.DOUBLE -> DoubleConstant.newInstance(number);
            case ColumnType.STRING -> StrConstant.newInstance(value);
            case ColumnType.VARCHAR -> new VarcharConstant(value);
            case ColumnType.SYMBOL -> new SymbolConstant(value, 0);
            case ColumnType.TIMESTAMP -> TimestampConstant.newInstance(number * 1_000_000L, ColumnType.TIMESTAMP_MICRO);
            case ColumnType.DATE -> DateConstant.newInstance(number * 1_000L);
            case ColumnType.UUID -> new UuidConstant(number, 2);
            case ColumnType.IPv4 -> IPv4Constant.newInstance(number);
            case ColumnType.LONG256 -> new Long256Constant(number, 2, 3, 4);
            case ColumnType.LONG128 -> new Long128Constant(number, 2);
            case ColumnType.GEOHASH -> Constants.getGeoHashConstant(number, 5);
            case ColumnType.INTERVAL -> new IntervalConstant(number, number + 1, intervalType);
            case ColumnType.DECIMAL -> new Decimal64Constant(number, ColumnType.getDecimalType(10, 2));
            default -> Constants.getNullConstant(tag);
        };
    }

    private static boolean isUnbuildable(String signature) {
        for (String[] unbuildable : UNBUILDABLE) {
            if (unbuildable[0].equals(signature)) {
                return true;
            }
        }
        return false;
    }
}
