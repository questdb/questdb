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
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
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
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.conditional.CoalesceFunctionFactory;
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
                "io.questdb.griffin.engine.functions.bind.CompiledFilterSymbolBindVariable",
                "io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction",
                "io.questdb.griffin.engine.functions.bind.NamedParameterLinkFunction",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchConstIntFunction",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchDualPicker",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchPicker",
                "io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory$SymbolSwitchSinglePicker",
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
}
