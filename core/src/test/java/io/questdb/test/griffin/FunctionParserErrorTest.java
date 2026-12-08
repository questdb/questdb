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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.Supplier;

public class FunctionParserErrorTest extends AbstractCairoTest {

    @Test
    public void testAdmitUnconstructedAndCreateFunctionPassthroughErrors() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
            final ObjList<Supplier<CairoException>> passthroughErrors = new ObjList<>();
            passthroughErrors.add(() -> CairoException.authorization().put("forbidden"));
            passthroughErrors.add(() -> CairoException.nonCritical().setOutOfMemory(true).put("oom"));
            passthroughErrors.add(() -> CairoException.nonCritical().setInterruption(true).put("interrupted"));
            passthroughErrors.add(() -> CairoException.queryCancelled());

            final IntList positions = new IntList();
            positions.add(3);
            for (int i = 0, n = passthroughErrors.size(); i < n; i++) {
                final Supplier<CairoException> supplier = passthroughErrors.getQuick(i);
                final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(new ThrowingFactory(supplier));
                final TrackingIntFunction deferArg = new TrackingIntFunction();
                final ObjList<Function> deferArgs = new ObjList<>();
                deferArgs.add(deferArg);
                final CairoException deferThrown = Assert.assertThrows(
                        CairoException.class,
                        () -> resolver.admitUnconstructed(descriptor, 7, "throwing_fn", deferArgs, positions, sqlExecutionContext)
                );
                Assert.assertTrue(
                        deferThrown.isAuthorizationError()
                                || deferThrown.isOutOfMemory()
                                || deferThrown.isInterruption()
                                || deferThrown.isCancellation()
                );
                // admitUnconstructed leaves argument ownership with the caller.
                Assert.assertEquals(0, deferArg.closeCount);

                final TrackingIntFunction createArg = new TrackingIntFunction();
                final ObjList<Function> createArgs = new ObjList<>();
                createArgs.add(createArg);
                final CairoException createThrown = Assert.assertThrows(
                        CairoException.class,
                        () -> resolver.createFunction(descriptor, 7, "throwing_fn", createArgs, positions, sqlExecutionContext)
                );
                Assert.assertTrue(
                        createThrown.isAuthorizationError()
                                || createThrown.isOutOfMemory()
                                || createThrown.isInterruption()
                                || createThrown.isCancellation()
                );
                // createFunction owns and closes arguments on failure.
                Assert.assertEquals(1, createArg.closeCount);
            }

            // A regular non-passthrough CairoException still wraps into SqlException.factoryFailure.
            final FunctionFactoryDescriptor nonPassthrough = new FunctionFactoryDescriptor(
                    new ThrowingFactory(() -> CairoException.nonCritical().put("internal bug"))
            );
            final TrackingIntFunction deferArg = new TrackingIntFunction();
            final ObjList<Function> deferArgs = new ObjList<>();
            deferArgs.add(deferArg);
            final SqlException deferWrapped = Assert.assertThrows(
                    SqlException.class,
                    () -> resolver.admitUnconstructed(nonPassthrough, 7, "throwing_fn", deferArgs, positions, sqlExecutionContext)
            );
            Assert.assertEquals(7, deferWrapped.getPosition());
            TestUtils.assertContains(deferWrapped.getFlyweightMessage(), "internal bug");
            Assert.assertEquals(0, deferArg.closeCount);

            final TrackingIntFunction createArg = new TrackingIntFunction();
            final ObjList<Function> createArgs = new ObjList<>();
            createArgs.add(createArg);
            final SqlException createWrapped = Assert.assertThrows(
                    SqlException.class,
                    () -> resolver.createFunction(nonPassthrough, 7, "throwing_fn", createArgs, positions, sqlExecutionContext)
            );
            Assert.assertEquals(7, createWrapped.getPosition());
            TestUtils.assertContains(createWrapped.getFlyweightMessage(), "internal bug");
            Assert.assertEquals(1, createArg.closeCount);
        });
    }

    @Test
    public void testFunctionParserErrorIsNotPersistent() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select * from " +
                    "(select cast(x as timestamp) ts, '0x05cb69971d94a00000192178ef80f0' as id, x from long_sequence(10) ) " +
                    "where ts between '2022-03-20' AND id <> '0x05ab6d9fabdabb00066a5db735d17a' AND id <> '0x05aba84839b9c7000006765675e630' AND id <> '0x05abc58d80ba1f000001ed05351873'")
                    .noLeakCheck()
                    .fails(153, "there is no matching operator `!=` with the argument types: BOOLEAN != STRING");
            runTestQuery();
        });
    }

    @Test
    public void testFunctionParserErrorIsNotPersistent2() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select abs(ln(1,2), 4) + 10+'asdf' from long_sequence(1);")
                    .noLeakCheck()
                    .fails(11, "wrong number of arguments for function `ln`; expected: 1, provided: 2");
            runTestQuery();
        });
    }

    @Test
    public void testFunctionParserErrorIsNotPersistent3() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select abs(1,2,3,4) from long_sequence(1)")
                    .noLeakCheck()
                    .fails(7, "there is no matching function `abs` with the argument types: (INT, INT, INT, INT)");
            runTestQuery();
        });
    }

    private void runTestQuery() throws Exception {
        assertQuery("select x from long_sequence(1) where x < 10 and x > 0")
                .noLeakCheck()
                .ddl(null)
                .returns("x\n1\n");
    }

    private static final class ThrowingFactory implements FunctionFactory {
        private final Supplier<CairoException> supplier;

        private ThrowingFactory(Supplier<CairoException> supplier) {
            this.supplier = supplier;
        }

        @Override
        public String getSignature() {
            return "throwing_fn(I)";
        }

        @Override
        public boolean isConstructionDeferrable(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration
        ) {
            throw supplier.get();
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            throw supplier.get();
        }
    }

    private static final class TrackingIntFunction extends IntFunction {
        private int closeCount;

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public int getInt(io.questdb.cairo.sql.Record rec) {
            return 0;
        }
    }
}
