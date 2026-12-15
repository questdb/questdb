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

package io.questdb.test.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.griffin.GenerationFault;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.FaultInjectedException;
import io.questdb.test.tools.FaultInjectingConfiguration;
import io.questdb.test.tools.FaultInjectingConfiguration.FaultMethod;
import io.questdb.test.tools.NativeFilter;
import org.junit.Assert;
import org.junit.Test;

/**
 * Pins the ownership contract of the async filter factory constructors. A throw part-way through one
 * of them never returns the factory, so {@code _close()} never runs and everything the constructor
 * allocated up to that point - the cursors' native records, the JIT bind variable memory, and the
 * per-worker filters it was handed - is unreachable unless the constructor itself releases it. The
 * constructors also consume everything else they are handed (the base factory, the filter, the compiled
 * filters and the bind variable functions), so these tests free nothing after the expected throw.
 * <p>
 * Each test injects the failure at exactly one point of the construction, through a configuration
 * getter or a {@link GenerationFault}, walking the fault down the ownership hand-offs: before the atom
 * exists (nobody owns the per-worker filters yet), inside the constructor of the atom's
 * {@code AsyncFilter} base (it has taken them, and frees them when its per-worker statistics fail),
 * inside the atom's own constructor (the frame sequence has not taken the atom, so the atom frees what
 * it took), and inside the frame sequence's constructor (which closes the atom on its own failure
 * path, so the factory must not close it a second time). The filters hold native memory and count
 * their closes, as do the compiled filters and the bind variable function, so a leak fails the
 * {@code assertMemoryLeak} and a double free fails the close-count assertion.
 */
public class AsyncFilterFactoryConstructorTest extends AbstractCairoTest {

    @Test
    public void testFactoryFreesPartialStateOnAtomFailure() throws Exception {
        assertConstructorFailureIsClean(false, FaultPoint.ATOM);
    }

    @Test
    public void testFactoryFreesPartialStateOnFrameSequenceFailure() throws Exception {
        assertConstructorFailureIsClean(false, FaultPoint.FRAME_SEQUENCE);
    }

    @Test
    public void testFactoryFreesPartialStateOnStatsFailure() throws Exception {
        assertConstructorFailureIsClean(false, FaultPoint.STATS);
    }

    @Test
    public void testFactoryReleasesEverythingOnClose() throws Exception {
        assertConstructorSuccessCloses(false);
    }

    @Test
    public void testJitFactoryFreesPartialStateOnAtomFailure() throws Exception {
        assertConstructorFailureIsClean(true, FaultPoint.ATOM);
    }

    @Test
    public void testJitFactoryFreesPartialStateOnBindVarMemoryFailure() throws Exception {
        assertConstructorFailureIsClean(true, FaultPoint.BIND_VAR_MEMORY);
    }

    @Test
    public void testJitFactoryFreesPartialStateOnFrameSequenceFailure() throws Exception {
        assertConstructorFailureIsClean(true, FaultPoint.FRAME_SEQUENCE);
    }

    @Test
    public void testJitFactoryFreesPartialStateOnStatsFailure() throws Exception {
        assertConstructorFailureIsClean(true, FaultPoint.STATS);
    }

    @Test
    public void testJitFactoryReleasesEverythingOnClose() throws Exception {
        assertConstructorSuccessCloses(true);
    }

    private static void assertConstructorFailureIsClean(boolean isJit, FaultPoint faultPoint) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final CairoConfiguration configuration = faultPoint.faultMethod != null
                    ? new FaultInjectingConfiguration(engine.getConfiguration(), faultPoint.faultMethod, faultPoint)
                    : engine.getConfiguration();
            final RecordCursorFactory base = select("SELECT * FROM x");
            final NativeFilter filter = new NativeFilter();
            final CloseCountingCompiledFilter compiledFilter = new CloseCountingCompiledFilter();
            final CloseCountingCountOnlyFilter compiledCountOnlyFilter = new CloseCountingCountOnlyFilter();
            final NativeFilter bindVarFunction = new NativeFilter();
            final ObjList<Function> bindVarFunctions = new ObjList<>();
            bindVarFunctions.add(bindVarFunction);
            // Handed over to the factory, which passes them to the atom.
            final NativeFilter perWorkerFilter = new NativeFilter();
            final ObjList<Function> perWorkerFilters = new ObjList<>();
            perWorkerFilters.add(perWorkerFilter);

            if (faultPoint == FaultPoint.STATS) {
                GenerationFault.FILTER_STATS.arm();
            }
            try {
                newFactory(isJit, configuration, base, filter, compiledFilter, compiledCountOnlyFilter, bindVarFunctions, perWorkerFilters);
                Assert.fail("expected the injected " + faultPoint + " failure to propagate");
            } catch (FaultInjectedException expected) {
                Assert.assertEquals(faultPoint, expected.faultPoint);
            } catch (OutOfMemoryError expected) {
                Assert.assertEquals(FaultPoint.STATS, faultPoint);
                Assert.assertEquals(GenerationFault.FILTER_STATS.name(), expected.getMessage());
                Assert.assertEquals(0, expected.getSuppressed().length);
            } finally {
                GenerationFault.disarm();
            }

            Assert.assertEquals("the per-worker filter must be closed exactly once", 1, perWorkerFilter.closeCount);
            Assert.assertEquals("the filter must be closed exactly once", 1, filter.closeCount);
            Assert.assertEquals("the compiled filter must be closed exactly once", 1, compiledFilter.closeCount);
            Assert.assertEquals(
                    "the count-only filter must be closed exactly once",
                    1,
                    compiledCountOnlyFilter.closeCount
            );
            Assert.assertEquals(
                    "the bind variable function must be closed exactly once",
                    1,
                    bindVarFunction.closeCount
            );
        });
    }

    private static void assertConstructorSuccessCloses(boolean isJit) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final NativeFilter filter = new NativeFilter();
            final NativeFilter perWorkerFilter = new NativeFilter();
            final ObjList<Function> perWorkerFilters = new ObjList<>();
            perWorkerFilters.add(perWorkerFilter);

            final RecordCursorFactory factory = newFactory(
                    isJit,
                    engine.getConfiguration(),
                    select("SELECT * FROM x"),
                    filter,
                    new CompiledFilter(),
                    new CompiledCountOnlyFilter(),
                    new ObjList<>(),
                    perWorkerFilters
            );
            factory.close();

            // The factory owns everything once it is built, so it closes each of them exactly once.
            Assert.assertEquals(1, filter.closeCount);
            Assert.assertEquals(1, perWorkerFilter.closeCount);
        });
    }

    private static RecordCursorFactory newFactory(
            boolean isJit,
            CairoConfiguration configuration,
            RecordCursorFactory base,
            Function filter,
            CompiledFilter compiledFilter,
            CompiledCountOnlyFilter compiledCountOnlyFilter,
            ObjList<Function> bindVarFunctions,
            ObjList<Function> perWorkerFilters
    ) {
        final PageFrameReduceTaskFactory reduceTaskFactory =
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
        if (isJit) {
            return new AsyncJitFilteredRecordCursorFactory(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    base,
                    new AsyncFilterResources(compiledFilter, compiledCountOnlyFilter, null, bindVarFunctions, filter, new IntHashSet(), perWorkerFilters),
                    reduceTaskFactory,
                    null,
                    0,
                    1,
                    false,
                    null
            );
        }
        // The Java filter path takes neither the compiled filters nor the bind variable functions, so
        // they stay the caller's; free the ones this test built for the JIT signature.
        Misc.free(compiledFilter);
        Misc.free(compiledCountOnlyFilter);
        Misc.freeObjList(bindVarFunctions);
        return new AsyncFilteredRecordCursorFactory(
                engine,
                configuration,
                engine.getMessageBus(),
                base,
                filter,
                new IntHashSet(),
                reduceTaskFactory,
                perWorkerFilters,
                null,
                0,
                1,
                false,
                null
        );
    }

    private static class CloseCountingCountOnlyFilter extends CompiledCountOnlyFilter {
        private int closeCount;

        @Override
        public void close() {
            closeCount++;
            super.close();
        }
    }

    private static class CloseCountingCompiledFilter extends CompiledFilter {
        private int closeCount;

        @Override
        public void close() {
            closeCount++;
            super.close();
        }
    }

    private enum FaultPoint {
        // Read by the factory constructor to size the JIT bind variable memory, i.e. after the cursors
        // are built and before anything takes the per-worker filters over.
        BIND_VAR_MEMORY(FaultMethod.SQL_JIT_BIND_VARS_MEMORY_PAGE_SIZE),
        // Checked by the AsyncFilter constructor the atom calls first, which has taken the filter
        // resources by then and allocates the per-worker selectivity statistics.
        STATS(null),
        // Read by the AsyncFilterAtom constructor, which has already taken the per-worker filters.
        ATOM(FaultMethod.SQL_PARALLEL_FILTER_PRE_TOUCH_THRESHOLD),
        // Read by the PageFrameSequence constructor, which owns the atom by then and closes it on its
        // own failure path.
        FRAME_SEQUENCE(FaultMethod.CIRCUIT_BREAKER_CONFIGURATION);

        private final FaultMethod faultMethod;

        FaultPoint(FaultMethod faultMethod) {
            this.faultMethod = faultMethod;
        }
    }
}
