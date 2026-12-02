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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlCodeGenerator;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.QuaternaryFunction;
import io.questdb.griffin.engine.functions.RuntimeConstFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.bool.NotFunctionFactory;
import io.questdb.griffin.engine.functions.bool.OrFunctionFactory;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.conditional.CoalesceFunctionFactory;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.eq.EqIntFunctionFactory;
import io.questdb.griffin.engine.functions.math.AddIntFunctionFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjStack;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

public class FunctionComplexityTest extends AbstractCairoTest {

    @Test
    public void testAddComplexityOverflowCap() throws Exception {
        assertMemoryLeak(() -> {
            int result = Function.addComplexity(Function.COMPLEXITY_MAX, 100);
            Assert.assertEquals(Function.COMPLEXITY_MAX, result);
        });
    }

    @Test
    public void testAddComplexitySum() throws Exception {
        assertMemoryLeak(() -> {
            int result = Function.addComplexity(3, 5);
            Assert.assertEquals(8, result);
        });
    }

    @Test
    public void testCastAddsComplexity() throws Exception {
        assertMemoryLeak(() -> {
            // a::DOUBLE on a column has complexity COMPLEXITY_CAST + COMPLEXITY_COLUMN = 4,
            // which exceeds default threshold (3) and triggers materialization
            execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts)");
            assertQuery("SELECT a::DOUBLE AS x FROM t ORDER BY x")
                    .noLeakCheck()
                    .assertsPlan("""
                            Encode sort light
                              keys: [x]
                                VirtualRecord
                                  functions: [a::double]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testColumnComplexity() throws Exception {
        assertMemoryLeak(() -> {
            try (Function col = IntColumn.newInstance(0)) {
                Assert.assertEquals(Function.COMPLEXITY_COLUMN, col.getComplexity());
            }
        });
    }

    @Test
    public void testComplexityConstants() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertEquals(0, Function.COMPLEXITY_NONE);
            Assert.assertEquals(1, Function.COMPLEXITY_COLUMN);
            Assert.assertEquals(2, Function.COMPLEXITY_ARITHMETIC);
            Assert.assertEquals(3, Function.COMPLEXITY_CAST);
            Assert.assertEquals(10, Function.COMPLEXITY_STRING_OP);
            Assert.assertEquals(30, Function.COMPLEXITY_GEO);
            Assert.assertEquals(50, Function.COMPLEXITY_REGEX);
            Assert.assertEquals(80, Function.COMPLEXITY_JSON);
            Assert.assertEquals(1000, Function.COMPLEXITY_SUBQUERY);
            Assert.assertEquals(10_000, Function.COMPLEXITY_MAX);
        });
    }

    @Test
    public void testConstantComplexity() throws Exception {
        assertMemoryLeak(() -> {
            try (Function constant = IntConstant.newInstance(42)) {
                Assert.assertEquals(Function.COMPLEXITY_NONE, constant.getComplexity());
            }
        });
    }

    @Test
    public void testLargeAddComplexityDoesNotOverflow() throws Exception {
        assertMemoryLeak(() -> {
            int result = Function.addComplexity(Integer.MAX_VALUE, Integer.MAX_VALUE);
            Assert.assertEquals(Function.COMPLEXITY_MAX, result);
        });
    }

    @Test
    public void testRuntimeConstAndVarLenComplexityDefaults() throws Exception {
        assertMemoryLeak(() -> {
            // Leaf variable-length columns and constants stay at COMPLEXITY_COLUMN / COMPLEXITY_NONE
            try (
                    Function strCol = new StrColumn(0);
                    Function vcCol = new VarcharColumn(1);
                    Function strConst = StrConstant.newInstance("abc");
                    Function vcConst = new VarcharConstant("abc")
            ) {
                Assert.assertEquals(Function.COMPLEXITY_COLUMN, strCol.getComplexity());
                Assert.assertEquals(Function.COMPLEXITY_COLUMN, vcCol.getComplexity());
                Assert.assertEquals(Function.COMPLEXITY_NONE, strConst.getComplexity());
                Assert.assertEquals(Function.COMPLEXITY_NONE, vcConst.getComplexity());
            }

            // RuntimeConstFunction caches its argument once in init() -> per-row complexity is COMPLEXITY_NONE
            final RuntimeConstFunction folded = RuntimeConstFunction.newInstance(new IntFunction() {
                @Override
                public int getComplexity() {
                    return Function.COMPLEXITY_GEO;
                }

                @Override
                public int getInt(Record rec) {
                    return 42;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try (folded) {
                Assert.assertEquals(Function.COMPLEXITY_NONE, folded.getComplexity());
                Assert.assertEquals(Function.COMPLEXITY_NONE, folded.getOwnComplexity());
            }

            // Composite variable-length producers default to COMPLEXITY_STRING_OP, while zero-copy passthroughs
            // (coalesce, nullif, case) and SYMBOL->STRING casts do not incur COMPLEXITY_STRING_OP
            execute("CREATE TABLE t (a INT, s VARCHAR, str STRING, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT trim(s) FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT concat(s, '_x') FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT a::STRING FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT s::DOUBLE FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_CAST + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT sym::STRING FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT coalesce(s, 'z') FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT nullif(s, 'z') FROM t")
            );
            Assert.assertEquals(
                    5 + Function.COMPLEXITY_COLUMN + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT CASE WHEN a > 0 THEN s ELSE 'z' END FROM t")
            );
        });
    }

    @Test
    public void testIsExpensiveDirectScanFilterIsLinearIterativeAndSaturationSafe() throws Exception {
        assertMemoryLeak(() -> {
            // Trivial inputs
            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(null));
            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(IntConstant.newInstance(1)));
            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(IntColumn.newInstance(0)));

            // Non-composite custom leaf overriding only getComplexity() remains detected as expensive
            final Function customExpensiveLeaf = new IntFunction() {
                @Override
                public int getComplexity() {
                    return Function.COMPLEXITY_GEO;
                }

                @Override
                public int getInt(Record rec) {
                    return 0;
                }

                @Override
                public void toPlan(PlanSink sink) {
                    sink.val("custom_leaf");
                }
            };
            Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(customExpensiveLeaf));

            // All composite arities (Unary, Binary, Ternary, Quaternary, MultiArg) including null children
            final Function cheapLeaf = IntColumn.newInstance(0);
            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubTernary(null, cheapLeaf, null, Function.COMPLEXITY_NONE)));
            Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubTernary(null, customExpensiveLeaf, null, Function.COMPLEXITY_NONE)));
            Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubTernary(cheapLeaf, cheapLeaf, cheapLeaf, Function.COMPLEXITY_STRING_OP)));

            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubQuaternary(null, cheapLeaf, null, cheapLeaf, Function.COMPLEXITY_NONE)));
            Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubQuaternary(cheapLeaf, cheapLeaf, cheapLeaf, customExpensiveLeaf, Function.COMPLEXITY_NONE)));
            Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubQuaternary(cheapLeaf, cheapLeaf, cheapLeaf, cheapLeaf, Function.COMPLEXITY_STRING_OP)));

            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubMultiArg(null, Function.COMPLEXITY_NONE)));
            final ObjList<Function> multiArgs = new ObjList<>();
            multiArgs.add(cheapLeaf);
            multiArgs.add(null);
            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubMultiArg(multiArgs, Function.COMPLEXITY_NONE)));
            Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubMultiArg(multiArgs, Function.COMPLEXITY_STRING_OP)));
            multiArgs.add(customExpensiveLeaf);
            Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(new StubMultiArg(multiArgs, Function.COMPLEXITY_NONE)));

            // Deep right-deep coalesce, +, and unary NOT chains of depth 20,000 (> COMPLEXITY_MAX and
            // deeper than default JVM stack for recursive walks): O(N), zero calls to leaf getComplexity()
            // or isConstant(), and never misclassified at COMPLEXITY_MAX.
            final int depth = 20_000;
            final long[] forbiddenLeafCalls = new long[1];
            final long[] leafOwnCalls = new long[1];

            final CoalesceFunctionFactory coalesceFactory = new CoalesceFunctionFactory();
            final AddIntFunctionFactory addFactory = new AddIntFunctionFactory();
            final NotFunctionFactory notFactory = new NotFunctionFactory();
            final EqIntFunctionFactory eqFactory = new EqIntFunctionFactory();
            final ObjList<Function> args = new ObjList<>(2);
            final IntList pos = new IntList(2);
            pos.add(0);
            pos.add(0);

            Function coalesceAcc = new CountingLeaf(forbiddenLeafCalls, leafOwnCalls);
            for (int i = 0; i < depth; i++) {
                args.clear();
                args.add(new CountingLeaf(forbiddenLeafCalls, leafOwnCalls));
                args.add(coalesceAcc);
                coalesceAcc = coalesceFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
            }
            try {
                Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(coalesceAcc));
                Assert.assertEquals(0, forbiddenLeafCalls[0]);
                Assert.assertEquals(depth + 1, leafOwnCalls[0]);
            } finally {
                closeFunctionTreeIteratively(coalesceAcc);
            }

            leafOwnCalls[0] = 0;
            Function addAcc = new CountingLeaf(forbiddenLeafCalls, leafOwnCalls);
            for (int i = 0; i < depth; i++) {
                args.clear();
                args.add(new CountingLeaf(forbiddenLeafCalls, leafOwnCalls));
                args.add(addAcc);
                addAcc = addFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
            }
            try {
                Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(addAcc));
                Assert.assertEquals(0, forbiddenLeafCalls[0]);
                Assert.assertEquals(depth + 1, leafOwnCalls[0]);
            } finally {
                closeFunctionTreeIteratively(addAcc);
            }

            leafOwnCalls[0] = 0;
            args.clear();
            args.add(new CountingLeaf(forbiddenLeafCalls, leafOwnCalls));
            args.add(IntConstant.newInstance(1));
            Function notAcc = eqFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
            final IntList pos1 = new IntList(1);
            pos1.add(0);
            for (int i = 0; i < depth; i++) {
                args.clear();
                args.add(notAcc);
                notAcc = notFactory.newInstance(0, args, pos1, configuration, sqlExecutionContext);
            }
            try {
                Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(notAcc));
                Assert.assertEquals(0, forbiddenLeafCalls[0]);
                Assert.assertEquals(1, leafOwnCalls[0]);
            } finally {
                closeFunctionTreeIteratively(notAcc);
            }

            // 10,000-branch cheap OR saturates getComplexity() at COMPLEXITY_MAX yet remains cheap;
            // adding one expensive leaf inside the saturated OR still reports expensive=true.
            final OrFunctionFactory orFactory = new OrFunctionFactory();
            args.clear();
            args.add(IntColumn.newInstance(0));
            args.add(IntConstant.newInstance(1));
            Function orAcc = eqFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
            for (int i = 2; i <= Function.COMPLEXITY_MAX; i++) {
                args.clear();
                args.add(IntColumn.newInstance(0));
                args.add(IntConstant.newInstance(i));
                final Function eq = eqFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
                args.clear();
                args.add(orAcc);
                args.add(eq);
                orAcc = orFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
            }
            Assert.assertEquals(Function.COMPLEXITY_MAX, orAcc.getComplexity());
            Assert.assertFalse(SqlCodeGenerator.isExpensiveDirectScanFilter(orAcc));

            args.clear();
            args.add(customExpensiveLeaf);
            args.add(IntConstant.newInstance(0));
            final Function expensiveEq = eqFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
            args.clear();
            args.add(orAcc);
            args.add(expensiveEq);
            final Function saturatedWithExpensive = orFactory.newInstance(0, args, pos, configuration, sqlExecutionContext);
            try {
                Assert.assertEquals(Function.COMPLEXITY_MAX, saturatedWithExpensive.getComplexity());
                Assert.assertTrue(SqlCodeGenerator.isExpensiveDirectScanFilter(saturatedWithExpensive));
            } finally {
                closeFunctionTreeIteratively(saturatedWithExpensive);
            }
        });
    }

    @Test
    public void testBinaryAndMultiArgFunctionClose() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Null-safe BinaryFunction.close() and custom override calling BinaryFunction.super.close()
            final int[] closeCount = new int[1];
            final Function leaf = new IntFunction() {
                @Override
                public void close() {
                    closeCount[0]++;
                }

                @Override
                public int getInt(Record rec) {
                    return 0;
                }
            };
            final BinaryFunction nullSides = new StubBinary(null, null);
            nullSides.close();

            final int[] customCloseCount = new int[1];
            final BinaryFunction customOverride = new StubBinary(leaf, null) {
                @Override
                public void close() {
                    customCloseCount[0]++;
                    super.close();
                }
            };
            customOverride.close();
            Assert.assertEquals(1, customCloseCount[0]);
            Assert.assertEquals(1, closeCount[0]);

            // 2. MultiArgFunction.close(): handles null args(), null slots, closes non-null args,
            //    nulls each slot for idempotent double-close, and preserves custom super.close() overrides.
            new StubMultiArg(null, Function.COMPLEXITY_NONE).close();

            closeCount[0] = 0;
            final ObjList<Function> multiArgs = new ObjList<>();
            multiArgs.add(null);
            multiArgs.add(leaf);
            multiArgs.add(leaf);
            final StubMultiArg multi = new StubMultiArg(multiArgs, Function.COMPLEXITY_NONE);
            multi.close();
            Assert.assertEquals(2, closeCount[0]);
            Assert.assertNull(multiArgs.getQuick(1));
            Assert.assertNull(multiArgs.getQuick(2));
            // Second close must be an idempotent no-op because slots were nulled out.
            multi.close();
            Assert.assertEquals(2, closeCount[0]);

            // 3. Moderately deep BinaryFunction and MultiArgFunction chains close cleanly on default -Xss1m
            //    (direct null-checked close() avoids the 2x/5x Misc.free stack amplification).
            final CoalesceFunctionFactory coalesceFactory = new CoalesceFunctionFactory();
            final ObjList<Function> binArgs = new ObjList<>(2);
            final IntList pos = new IntList(2);
            pos.add(0);
            pos.add(0);
            closeCount[0] = 0;
            Function binChain = leaf;
            final int chainDepth = 2_500;
            for (int i = 0; i < chainDepth; i++) {
                binArgs.clear();
                binArgs.add(leaf);
                binArgs.add(binChain);
                binChain = coalesceFactory.newInstance(0, binArgs, pos, configuration, sqlExecutionContext);
            }
            binChain.close();
            Assert.assertEquals(chainDepth + 1, closeCount[0]);

            closeCount[0] = 0;
            Function multiChain = leaf;
            for (int i = 0; i < chainDepth; i++) {
                final ObjList<Function> nested = new ObjList<>(2);
                nested.add(leaf);
                nested.add(multiChain);
                multiChain = new StubMultiArg(nested, Function.COMPLEXITY_NONE);
            }
            multiChain.close();
            Assert.assertEquals(chainDepth + 1, closeCount[0]);
        });
    }

    private static class StubBinary extends IntFunction implements BinaryFunction {
        private final Function left;
        private final Function right;

        private StubBinary(Function left, Function right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public int getInt(Record rec) {
            return 0;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return right;
        }
    }

    private static void closeFunctionTreeIteratively(Function root) {
        if (root == null) {
            return;
        }
        final ObjStack<Function> stack = new ObjStack<>();
        stack.push(root);
        while (stack.notEmpty()) {
            final Function cur = stack.pop();
            if (cur instanceof UnaryFunction u) {
                if (u.getArg() != null) {
                    stack.push(u.getArg());
                }
            } else if (cur instanceof BinaryFunction b) {
                if (b.getLeft() != null) {
                    stack.push(b.getLeft());
                }
                if (b.getRight() != null) {
                    stack.push(b.getRight());
                }
            } else if (cur instanceof TernaryFunction t) {
                if (t.getLeft() != null) {
                    stack.push(t.getLeft());
                }
                if (t.getCenter() != null) {
                    stack.push(t.getCenter());
                }
                if (t.getRight() != null) {
                    stack.push(t.getRight());
                }
            } else if (cur instanceof QuaternaryFunction q) {
                if (q.getFunc0() != null) {
                    stack.push(q.getFunc0());
                }
                if (q.getFunc1() != null) {
                    stack.push(q.getFunc1());
                }
                if (q.getFunc2() != null) {
                    stack.push(q.getFunc2());
                }
                if (q.getFunc3() != null) {
                    stack.push(q.getFunc3());
                }
            } else if (cur instanceof MultiArgFunction m) {
                final ObjList<Function> args = m.args();
                if (args != null) {
                    for (int i = 0, n = args.size(); i < n; i++) {
                        final Function arg = args.getQuick(i);
                        if (arg != null) {
                            stack.push(arg);
                        }
                    }
                }
            } else {
                cur.close();
            }
        }
    }

    @Test
    public void testNoCompositeFunctionOverridesGetComplexityWithoutGetOwnComplexity() throws Exception {
        final URL location = Function.class.getProtectionDomain().getCodeSource().getLocation();
        Assert.assertNotNull(location);
        final Path root = new File(location.toURI()).toPath();
        final Path functionsDir = root.resolve("io/questdb/griffin/engine/functions");
        if (!Files.isDirectory(functionsDir)) {
            return;
        }

        final Set<String> baseArityInterfaces = Set.of(
                UnaryFunction.class.getName(),
                BinaryFunction.class.getName(),
                TernaryFunction.class.getName(),
                QuaternaryFunction.class.getName(),
                MultiArgFunction.class.getName()
        );
        final Set<String> explicitComplexityAllowlist = Set.of(
                RuntimeConstFunction.class.getName(),
                "io.questdb.griffin.engine.functions.str.TrimVarcharFunctionFactory$ConstFunc",
                "io.questdb.griffin.engine.functions.bool.OrFunctionFactory$MyBooleanFunction",
                "io.questdb.griffin.engine.functions.bool.AndFunctionFactory$AndBooleanFunction",
                "io.questdb.griffin.engine.functions.bool.AndFunctionFactory$TernaryAndBooleanFunction",
                "io.questdb.griffin.engine.functions.bool.AndFunctionFactory$QuaternaryAndBooleanFunction"
        );

        final List<String> violations = new ArrayList<>();
        int compositeCount = 0;
        final ClassLoader loader = Function.class.getClassLoader();
        try (Stream<Path> paths = Files.walk(functionsDir)) {
            for (Path p : (Iterable<Path>) paths.filter(path -> path.toString().endsWith(".class"))::iterator) {
                final String rel = root.relativize(p).toString();
                final String className = rel.substring(0, rel.length() - ".class".length()).replace(File.separatorChar, '.');
                final Class<?> clazz = Class.forName(className, false, loader);
                if (!Function.class.isAssignableFrom(clazz)) {
                    continue;
                }
                final boolean isComposite = UnaryFunction.class.isAssignableFrom(clazz)
                        || BinaryFunction.class.isAssignableFrom(clazz)
                        || TernaryFunction.class.isAssignableFrom(clazz)
                        || QuaternaryFunction.class.isAssignableFrom(clazz)
                        || MultiArgFunction.class.isAssignableFrom(clazz);
                if (!isComposite || baseArityInterfaces.contains(className)) {
                    continue;
                }
                compositeCount++;
                final boolean declaresComplexity = declaresNoArgMethod(clazz, "getComplexity");
                if (!declaresComplexity) {
                    continue;
                }
                final boolean declaresOwn = declaresNoArgMethod(clazz, "getOwnComplexity");
                if (!declaresOwn || !explicitComplexityAllowlist.contains(className)) {
                    violations.add(className + " (declaresOwn=" + declaresOwn + ")");
                }
            }
        }
        Assert.assertTrue("Expected > 100 composite Function classes, scanned " + compositeCount, compositeCount > 100);
        Assert.assertTrue(
                "Composite Function classes must override getOwnComplexity() instead of getComplexity(): " + violations,
                violations.isEmpty()
        );
    }

    @Test
    public void testNoNonArityFunctionHoldsChildFunctionsOutsideAllowlist() throws Exception {
        final URL location = Function.class.getProtectionDomain().getCodeSource().getLocation();
        Assert.assertNotNull(location);
        final Path root = new File(location.toURI()).toPath();
        final Path functionsDir = root.resolve("io/questdb/griffin/engine/functions");
        if (!Files.isDirectory(functionsDir)) {
            return;
        }

        // Concrete non-aggregate, non-window Function classes that hold child Function fields without
        // implementing an arity interface. Keep this list tight: any new composite wrapper should
        // implement Unary/Binary/Ternary/Quaternary/MultiArgFunction so AST walkers
        // (isExpensiveDirectScanFilter, validateAnchorPurity, offerStateTo, foldBoundaryArgs) see it.
        final Set<String> allowlist = Set.of(
                "io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction",
                "io.questdb.griffin.engine.functions.activity.CancelQueryFunctionFactory$Func",
                "io.questdb.griffin.engine.functions.bind.CompiledFilterSymbolBindVariable",
                "io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction",
                "io.questdb.griffin.engine.functions.bind.NamedParameterLinkFunction",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchConstIntFunction",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchDualPicker",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchPicker",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchSinglePicker",
                "io.questdb.griffin.engine.functions.date.TimestampSequenceFunctionFactory$TimestampSequenceFunction",
                "io.questdb.griffin.engine.functions.date.TimestampSequenceFunctionFactory$TimestampSequenceVariableFunction",
                "io.questdb.griffin.engine.functions.geo.GeoDistanceMetersFunctionFactory$ConstPoint1GeoDistanceFunction",
                "io.questdb.griffin.engine.functions.geo.GeoDistanceMetersFunctionFactory$GeoDistanceFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractBooleanFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractDateFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractFloatFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractIntFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractLongFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractShortFunction",
                "io.questdb.griffin.engine.functions.json.JsonExtractTimestampFunction",
                "io.questdb.griffin.engine.functions.str.ConcatFunctionFactory$ConstConcatFunction",
                "io.questdb.griffin.engine.functions.table.WaitWalFunction"
        );

        final List<String> violations = new ArrayList<>();
        final Set<String> seenAllowlisted = new HashSet<>();
        int scanned = 0;
        final ClassLoader loader = Function.class.getClassLoader();
        try (Stream<Path> paths = Files.walk(functionsDir)) {
            for (Path p : (Iterable<Path>) paths.filter(path -> path.toString().endsWith(".class"))::iterator) {
                final String rel = root.relativize(p).toString();
                final String className = rel.substring(0, rel.length() - ".class".length()).replace(File.separatorChar, '.');
                final Class<?> clazz = Class.forName(className, false, loader);
                if (!Function.class.isAssignableFrom(clazz)
                        || clazz.isInterface()
                        || Modifier.isAbstract(clazz.getModifiers())
                        || GroupByFunction.class.isAssignableFrom(clazz)
                        || RuntimeConstFunction.class.isAssignableFrom(clazz)
                        || className.contains(".window.")) {
                    continue;
                }
                scanned++;
                final boolean isArity = UnaryFunction.class.isAssignableFrom(clazz)
                        || BinaryFunction.class.isAssignableFrom(clazz)
                        || TernaryFunction.class.isAssignableFrom(clazz)
                        || QuaternaryFunction.class.isAssignableFrom(clazz)
                        || MultiArgFunction.class.isAssignableFrom(clazz);
                if (isArity || !holdsChildFunctionField(clazz)) {
                    continue;
                }
                if (allowlist.contains(className)) {
                    seenAllowlisted.add(className);
                } else {
                    violations.add(className);
                }
            }
        }
        Assert.assertTrue("Expected > 500 concrete Function classes, scanned " + scanned, scanned > 500);
        Assert.assertTrue(
                "Concrete Function classes holding child Function fields must implement an arity interface: " + violations,
                violations.isEmpty()
        );
        final Set<String> stale = new HashSet<>(allowlist);
        stale.removeAll(seenAllowlisted);
        Assert.assertTrue("Stale entries in non-arity child-holder allowlist: " + stale, stale.isEmpty());
    }

    private static boolean holdsChildFunctionField(Class<?> clazz) {
        for (Class<?> cur = clazz; cur != null && cur != Object.class; cur = cur.getSuperclass()) {
            for (Field f : cur.getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers())) {
                    continue;
                }
                final Class<?> ft = f.getType();
                if (Function.class.isAssignableFrom(ft)) {
                    return true;
                }
                if (ft.isArray() && Function.class.isAssignableFrom(ft.getComponentType())) {
                    return true;
                }
                if ((ObjList.class.isAssignableFrom(ft) || ReadOnlyObjList.class.isAssignableFrom(ft))
                        && f.getGenericType().getTypeName().contains("Function")) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean declaresNoArgMethod(Class<?> clazz, String name) {
        try {
            final Method m = clazz.getDeclaredMethod(name);
            return m.getParameterCount() == 0;
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    private int columnComplexity(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            RecordCursorFactory current = factory;
            while (current != null && !(current instanceof VirtualRecordCursorFactory)) {
                current = current.getBaseFactory();
            }
            Assert.assertNotNull(current);
            return ((VirtualRecordCursorFactory) current).getColumnComplexity(0);
        }
    }

    private static final class CountingLeaf extends IntFunction {
        private final long[] forbiddenCalls;
        private final long[] ownCalls;

        CountingLeaf(long[] forbiddenCalls, long[] ownCalls) {
            this.forbiddenCalls = forbiddenCalls;
            this.ownCalls = ownCalls;
        }

        @Override
        public int getComplexity() {
            // Non-composite leaf: isExpensiveDirectScanFilter() calls getComplexity() directly once
            ownCalls[0]++;
            return Function.COMPLEXITY_COLUMN;
        }

        @Override
        public int getInt(Record rec) {
            return 1;
        }

        @Override
        public int getOwnComplexity() {
            ownCalls[0]++;
            return Function.COMPLEXITY_COLUMN;
        }

        @Override
        public boolean isConstant() {
            forbiddenCalls[0]++;
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            forbiddenCalls[0]++;
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("counting_leaf");
        }
    }

    private static final class StubMultiArg extends BooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;
        private final int own;

        StubMultiArg(ObjList<Function> args, int own) {
            this.args = args;
            this.own = own;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }

        @Override
        public int getOwnComplexity() {
            return own;
        }
    }

    private static final class StubQuaternary extends BooleanFunction implements QuaternaryFunction {
        private final Function f0;
        private final Function f1;
        private final Function f2;
        private final Function f3;
        private final int own;

        StubQuaternary(Function f0, Function f1, Function f2, Function f3, int own) {
            this.f0 = f0;
            this.f1 = f1;
            this.f2 = f2;
            this.f3 = f3;
            this.own = own;
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }

        @Override
        public Function getFunc0() {
            return f0;
        }

        @Override
        public Function getFunc1() {
            return f1;
        }

        @Override
        public Function getFunc2() {
            return f2;
        }

        @Override
        public Function getFunc3() {
            return f3;
        }

        @Override
        public int getOwnComplexity() {
            return own;
        }
    }

    private static final class StubTernary extends BooleanFunction implements TernaryFunction {
        private final Function center;
        private final Function left;
        private final int own;
        private final Function right;

        StubTernary(Function left, Function center, Function right, int own) {
            this.left = left;
            this.center = center;
            this.right = right;
            this.own = own;
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }

        @Override
        public Function getCenter() {
            return center;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public int getOwnComplexity() {
            return own;
        }

        @Override
        public Function getRight() {
            return right;
        }
    }
}
