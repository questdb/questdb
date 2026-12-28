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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursor;
import io.questdb.std.BytecodeAssembler;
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
import org.junit.Before;
import org.junit.Test;

/**
 * Pins the ownership contract of the async WINDOW JOIN factory constructors. Each constructor
 * consumes the base factories, the join metadata, the filters, the window functions and the
 * group-by functions on entry, so on a throw part-way through it releases every consumed handle
 * exactly once and the caller frees nothing. {@link CountingFactory} and {@link CountingSlaveFactory}
 * implement {@code RecordCursorFactory} directly, without the idempotency guard of
 * {@code AbstractRecordCursorFactory}, so a double close shows up as a count of 2.
 * <p>
 * Each test injects the failure at exactly one point of the construction, walking the fault down the
 * ownership hand-offs the ctor comment describes:
 * <ul>
 *   <li>EARLY_METADATA: {@code slaveFactory.getMetadata()} throws before the atom constructor is
 *       entered, verifying that asserts and metadata reads run inside the ctor's {@code try} and
 *       every consumed input is released even before the atom takes ownership;</li>
 *   <li>ATOM: {@code getSqlAsOfJoinLookAhead()} throws inside the AsyncWindowJoin(Fast)Atom constructor,
 *       which has already adopted the filters (it closes itself on its own ctor failure);</li>
 *   <li>FRAME_SEQUENCE: {@code getCircuitBreakerConfiguration()} throws inside the PageFrameSequence
 *       constructor, which owns the atom by then and closes it on its own failure path (so the factory
 *       must not close it a second time);</li>
 *   <li>CURSOR: {@code getMetadata()} throws inside the AsyncWindowJoinRecordCursor constructor, which
 *       runs last, with a fully built frame sequence that only the factory ctor's catch can release.
 *       Cursor construction reads no configuration, so this one is injected through the slave factory
 *       instead - see {@link CountingSlaveFactory}.</li>
 * </ul>
 * The filters hold native memory and count their closes, so a leak fails {@code assertMemoryLeak} and a
 * double free fails the close-count assertion.
 */
public class AsyncWindowJoinFactoryConstructorTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // Directly constructs legacy AsyncWindowJoin*RecordCursorFactory over PageFrameCursor base scans.
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
    }

    @Test
    public void testFastFactoryFreesAllInputsOnEarlyMetadataFailure() throws Exception {
        assertEarlyMetadataFailureIsClean(true);
    }

    @Test
    public void testFastFactoryFreesPartialStateOnAtomFailure() throws Exception {
        assertConstructorFailureIsClean(true, FaultPoint.ATOM);
    }

    @Test
    public void testFastFactoryFreesPartialStateOnCursorFailure() throws Exception {
        assertCursorFailureIsClean(true);
    }

    @Test
    public void testFastFactoryFreesPartialStateOnFrameSequenceFailure() throws Exception {
        assertConstructorFailureIsClean(true, FaultPoint.FRAME_SEQUENCE);
    }

    @Test
    public void testFastFactoryReleasesEverythingOnClose() throws Exception {
        assertConstructorSuccessCloses(true);
    }

    @Test
    public void testGeneralFactoryFreesAllInputsOnEarlyMetadataFailure() throws Exception {
        assertEarlyMetadataFailureIsClean(false);
    }

    @Test
    public void testGeneralFactoryFreesPartialStateOnAtomFailure() throws Exception {
        assertConstructorFailureIsClean(false, FaultPoint.ATOM);
    }

    @Test
    public void testGeneralFactoryFreesPartialStateOnCursorFailure() throws Exception {
        assertCursorFailureIsClean(false);
    }

    @Test
    public void testGeneralFactoryFreesPartialStateOnFrameSequenceFailure() throws Exception {
        assertConstructorFailureIsClean(false, FaultPoint.FRAME_SEQUENCE);
    }

    @Test
    public void testGeneralFactoryReleasesEverythingOnClose() throws Exception {
        assertConstructorSuccessCloses(false);
    }

    private static void assertConstructorFailureIsClean(boolean fast, FaultPoint faultPoint) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final CairoConfiguration configuration =
                    new FaultInjectingConfiguration(engine.getConfiguration(), faultPoint.faultMethod, faultPoint);
            // The factory ctor consumes the base factories, join metadata, and filters on entry,
            // so on a ctor throw it must close each exactly once and the caller frees nothing.
            final CountingFactory masterFactory = new CountingFactory(baseFactory("master"));
            final CountingFactory slaveFactory = new CountingFactory(baseFactory("slave"));
            final JoinRecordMetadata joinMetadata = new JoinRecordMetadata(engine.getConfiguration(), 0);

            final NativeFilter joinFilter = new NativeFilter();
            final NativeFilter perWorkerJoinFilter = new NativeFilter();
            final ObjList<Function> perWorkerJoinFilters = new ObjList<>();
            perWorkerJoinFilters.add(perWorkerJoinFilter);
            final NativeFilter masterFilter = new NativeFilter();
            final NativeFilter perWorkerMasterFilter = new NativeFilter();
            final ObjList<Function> perWorkerMasterFilters = new ObjList<>();
            perWorkerMasterFilters.add(perWorkerMasterFilter);

            try {
                if (fast) {
                    newFastFactory(configuration, masterFactory, slaveFactory, joinMetadata,
                            joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters);
                } else {
                    newGeneralFactory(configuration, masterFactory, slaveFactory, joinMetadata,
                            joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters);
                }
                Assert.fail("expected the injected " + faultPoint + " failure to propagate");
            } catch (FaultInjectedException expected) {
                Assert.assertEquals(faultPoint, expected.faultPoint);
            }

            Assert.assertEquals("master factory must be closed exactly once", 1, masterFactory.closeCount);
            Assert.assertEquals("slave factory must be closed exactly once", 1, slaveFactory.closeCount);
            Assert.assertEquals("owner join filter must be closed exactly once", 1, joinFilter.closeCount);
            Assert.assertEquals("per-worker join filter must be closed exactly once", 1, perWorkerJoinFilter.closeCount);
            Assert.assertEquals("owner master filter must be closed exactly once", 1, masterFilter.closeCount);
            Assert.assertEquals("per-worker master filter must be closed exactly once", 1, perWorkerMasterFilter.closeCount);
        });
    }

    private static void assertConstructorSuccessCloses(boolean fast) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final CountingFactory masterFactory = new CountingFactory(baseFactory("master"));
            final CountingFactory slaveFactory = new CountingFactory(baseFactory("slave"));
            final JoinRecordMetadata joinMetadata = new JoinRecordMetadata(engine.getConfiguration(), 0);

            final NativeFilter joinFilter = new NativeFilter();
            final NativeFilter perWorkerJoinFilter = new NativeFilter();
            final ObjList<Function> perWorkerJoinFilters = new ObjList<>();
            perWorkerJoinFilters.add(perWorkerJoinFilter);
            final NativeFilter masterFilter = new NativeFilter();
            final NativeFilter perWorkerMasterFilter = new NativeFilter();
            final ObjList<Function> perWorkerMasterFilters = new ObjList<>();
            perWorkerMasterFilters.add(perWorkerMasterFilter);

            final RecordCursorFactory factory = fast
                    ? newFastFactory(engine.getConfiguration(), masterFactory, slaveFactory, joinMetadata,
                    joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters)
                    : newGeneralFactory(engine.getConfiguration(), masterFactory, slaveFactory, joinMetadata,
                    joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters);
            // The factory owns everything once built, so a single close() frees each exactly once and,
            // through _close(), the base factories and the join metadata too.
            factory.close();

            Assert.assertEquals("master factory must be closed exactly once", 1, masterFactory.closeCount);
            Assert.assertEquals("slave factory must be closed exactly once", 1, slaveFactory.closeCount);
            Assert.assertEquals(1, joinFilter.closeCount);
            Assert.assertEquals(1, perWorkerJoinFilter.closeCount);
            Assert.assertEquals(1, masterFilter.closeCount);
            Assert.assertEquals(1, perWorkerMasterFilter.closeCount);
        });
    }

    /**
     * Fails the cursor constructor, the only fault point that reaches the factory ctor's catch with a
     * live frame sequence to release. The cursor reads no configuration, so the fault rides in on the
     * slave factory's {@code getMetadata()} instead: the cursor is the last thing the ctor builds, so
     * the last such call of the whole construction is the cursor's. Pass 0 counts the calls, pass 1
     * fails the last one. Building the cursor first - as the code did before this ownership fix -
     * moves that last call somewhere else, and the filter close-count assertions below go red.
     */
    private static void assertCursorFailureIsClean(boolean fast) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            int metadataCalls = 0;
            for (int pass = 0; pass < 2; pass++) {
                final CountingFactory masterFactory = new CountingFactory(baseFactory("master"));
                final RecordCursorFactory slaveFactory = baseFactory("slave");
                final JoinRecordMetadata joinMetadata = new JoinRecordMetadata(engine.getConfiguration(), 0);
                final CountingSlaveFactory countingSlaveFactory =
                        new CountingSlaveFactory(slaveFactory, pass == 0 ? 0 : metadataCalls, FaultPoint.CURSOR);

                final NativeFilter joinFilter = new NativeFilter();
                final NativeFilter perWorkerJoinFilter = new NativeFilter();
                final ObjList<Function> perWorkerJoinFilters = new ObjList<>();
                perWorkerJoinFilters.add(perWorkerJoinFilter);
                final NativeFilter masterFilter = new NativeFilter();
                final NativeFilter perWorkerMasterFilter = new NativeFilter();
                final ObjList<Function> perWorkerMasterFilters = new ObjList<>();
                perWorkerMasterFilters.add(perWorkerMasterFilter);

                if (pass == 0) {
                    final RecordCursorFactory factory = fast
                            ? newFastFactory(engine.getConfiguration(), masterFactory, countingSlaveFactory, joinMetadata,
                            joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters)
                            : newGeneralFactory(engine.getConfiguration(), masterFactory, countingSlaveFactory, joinMetadata,
                            joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters);
                    metadataCalls = countingSlaveFactory.calls;
                    Assert.assertTrue("the ctor must read the slave factory metadata", metadataCalls > 0);
                    // Owns everything on success, so this also releases the base factories and the metadata.
                    factory.close();
                    Assert.assertEquals("master factory must be closed exactly once", 1, masterFactory.closeCount);
                    Assert.assertEquals("slave factory must be closed exactly once", 1, countingSlaveFactory.closeCount);
                    continue;
                }

                try {
                    if (fast) {
                        newFastFactory(engine.getConfiguration(), masterFactory, countingSlaveFactory, joinMetadata,
                                joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters);
                    } else {
                        newGeneralFactory(engine.getConfiguration(), masterFactory, countingSlaveFactory, joinMetadata,
                                joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters);
                    }
                    Assert.fail("expected the injected CURSOR failure to propagate");
                } catch (FaultInjectedException expected) {
                    Assert.assertEquals(FaultPoint.CURSOR, expected.faultPoint);
                }

                Assert.assertEquals("master factory must be closed exactly once", 1, masterFactory.closeCount);
                Assert.assertEquals("slave factory must be closed exactly once", 1, countingSlaveFactory.closeCount);
                Assert.assertEquals("owner join filter must be closed exactly once", 1, joinFilter.closeCount);
                Assert.assertEquals("per-worker join filter must be closed exactly once", 1, perWorkerJoinFilter.closeCount);
                Assert.assertEquals("owner master filter must be closed exactly once", 1, masterFilter.closeCount);
                Assert.assertEquals("per-worker master filter must be closed exactly once", 1, perWorkerMasterFilter.closeCount);
            }
        });
    }

    private static void assertEarlyMetadataFailureIsClean(boolean fast) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final CountingFactory masterFactory = new CountingFactory(baseFactory("master"));
            final CountingSlaveFactory countingSlaveFactory =
                    new CountingSlaveFactory(baseFactory("slave"), 1, FaultPoint.EARLY_METADATA);
            final JoinRecordMetadata joinMetadata = new JoinRecordMetadata(engine.getConfiguration(), 0);

            final NativeFilter joinFilter = new NativeFilter();
            final NativeFilter perWorkerJoinFilter = new NativeFilter();
            final ObjList<Function> perWorkerJoinFilters = new ObjList<>();
            perWorkerJoinFilters.add(perWorkerJoinFilter);
            final NativeFilter masterFilter = new NativeFilter();
            final NativeFilter perWorkerMasterFilter = new NativeFilter();
            final ObjList<Function> perWorkerMasterFilters = new ObjList<>();
            perWorkerMasterFilters.add(perWorkerMasterFilter);

            final NativeFilter windowLoFunc = fast ? null : new NativeFilter();
            final NativeFilter windowHiFunc = fast ? null : new NativeFilter();
            final NativeFilter perWorkerWindowLoFunc = fast ? null : new NativeFilter();
            final NativeFilter perWorkerWindowHiFunc = fast ? null : new NativeFilter();
            final ObjList<Function> perWorkerWindowLoFuncs = fast ? null : new ObjList<>();
            final ObjList<Function> perWorkerWindowHiFuncs = fast ? null : new ObjList<>();
            if (!fast) {
                perWorkerWindowLoFuncs.add(perWorkerWindowLoFunc);
                perWorkerWindowHiFuncs.add(perWorkerWindowHiFunc);
            }

            try {
                if (fast) {
                    newFastFactory(engine.getConfiguration(), masterFactory, countingSlaveFactory, joinMetadata,
                            joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters);
                } else {
                    newGeneralFactory(engine.getConfiguration(), masterFactory, countingSlaveFactory, joinMetadata,
                            joinFilter, perWorkerJoinFilters, masterFilter, perWorkerMasterFilters,
                            windowLoFunc, windowHiFunc, perWorkerWindowLoFuncs, perWorkerWindowHiFuncs);
                }
                Assert.fail("expected the injected EARLY_METADATA failure to propagate");
            } catch (FaultInjectedException expected) {
                Assert.assertEquals(FaultPoint.EARLY_METADATA, expected.faultPoint);
            }

            Assert.assertEquals("master factory must be closed exactly once", 1, masterFactory.closeCount);
            Assert.assertEquals("slave factory must be closed exactly once", 1, countingSlaveFactory.closeCount);
            Assert.assertEquals("owner join filter must be closed exactly once", 1, joinFilter.closeCount);
            Assert.assertEquals("per-worker join filter must be closed exactly once", 1, perWorkerJoinFilter.closeCount);
            Assert.assertEquals("owner master filter must be closed exactly once", 1, masterFilter.closeCount);
            Assert.assertEquals("per-worker master filter must be closed exactly once", 1, perWorkerMasterFilter.closeCount);
            if (!fast) {
                Assert.assertEquals("owner windowLoFunc must be closed exactly once", 1, windowLoFunc.closeCount);
                Assert.assertEquals("owner windowHiFunc must be closed exactly once", 1, windowHiFunc.closeCount);
                Assert.assertEquals("per-worker windowLoFunc must be closed exactly once", 1, perWorkerWindowLoFunc.closeCount);
                Assert.assertEquals("per-worker windowHiFunc must be closed exactly once", 1, perWorkerWindowHiFunc.closeCount);
            }
        });
    }

    private static RecordCursorFactory baseFactory(String tableName) throws Exception {
        final RecordCursorFactory factory = select("SELECT * FROM " + tableName);
        return factory instanceof io.questdb.griffin.engine.QueryProgress
                ? ((io.questdb.griffin.engine.QueryProgress) factory).getBaseFactory()
                : factory;
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE master (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
    }

    private static RecordCursorFactory newFastFactory(
            CairoConfiguration configuration,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            JoinRecordMetadata joinMetadata,
            Function joinFilter,
            ObjList<Function> perWorkerJoinFilters,
            Function masterFilter,
            ObjList<Function> perWorkerMasterFilters
    ) {
        final PageFrameReduceTaskFactory reduceTaskFactory =
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
        final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
        return new AsyncWindowJoinFastRecordCursorFactory(
                engine,
                configuration,
                new BytecodeAssembler(),
                engine.getMessageBus(),
                joinMetadata,
                new GenericRecordMetadata(),
                null,                    // columnIndex
                masterFactory,
                slaveFactory,
                joinFilter,
                perWorkerJoinFilters,
                false,                   // includePrevailing
                0,                       // masterSymbolIndex
                0,                       // slaveSymbolIndex
                0L,                      // windowLo
                0L,                      // windowHi
                new ArrayColumnTypes(),  // valueTypes
                groupByFunctions,        // groupByFunctions (empty is a valid 0-function updater)
                null,                    // perWorkerGroupByFunctions
                new AsyncFilterResources(null, null, null, null, masterFilter, new IntHashSet(), perWorkerMasterFilters),
                null,                    // argumentColumnIndex
                reduceTaskFactory,
                1                        // workerCount
        );
    }

    private static RecordCursorFactory newGeneralFactory(
            CairoConfiguration configuration,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            JoinRecordMetadata joinMetadata,
            Function joinFilter,
            ObjList<Function> perWorkerJoinFilters,
            Function masterFilter,
            ObjList<Function> perWorkerMasterFilters
    ) {
        return newGeneralFactory(
                configuration,
                masterFactory,
                slaveFactory,
                joinMetadata,
                joinFilter,
                perWorkerJoinFilters,
                masterFilter,
                perWorkerMasterFilters,
                null,
                null,
                null,
                null
        );
    }

    private static RecordCursorFactory newGeneralFactory(
            CairoConfiguration configuration,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            JoinRecordMetadata joinMetadata,
            Function joinFilter,
            ObjList<Function> perWorkerJoinFilters,
            Function masterFilter,
            ObjList<Function> perWorkerMasterFilters,
            Function windowLoFunc,
            Function windowHiFunc,
            ObjList<Function> perWorkerWindowLoFuncs,
            ObjList<Function> perWorkerWindowHiFuncs
    ) {
        final PageFrameReduceTaskFactory reduceTaskFactory =
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
        final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
        return new AsyncWindowJoinRecordCursorFactory(
                engine,
                configuration,
                new BytecodeAssembler(),
                engine.getMessageBus(),
                joinMetadata,
                new GenericRecordMetadata(),
                null,                    // columnIndex
                masterFactory,
                slaveFactory,
                false,                   // includePrevailing
                joinFilter,
                perWorkerJoinFilters,
                0L,                      // windowLo
                0L,                      // windowHi
                windowLoFunc,
                windowHiFunc,
                perWorkerWindowLoFuncs,
                perWorkerWindowHiFuncs,
                0,                       // loSign
                0,                       // hiSign
                (char) 0,                // loTimeUnit
                (char) 0,                // hiTimeUnit
                null,                    // timestampDriver
                new ArrayColumnTypes(),  // valueTypes
                groupByFunctions,        // groupByFunctions
                null,                    // perWorkerGroupByFunctions
                new AsyncFilterResources(null, null, null, null, masterFilter, new IntHashSet(), perWorkerMasterFilters),
                null,                    // argumentColumnIndex
                reduceTaskFactory,
                1                        // workerCount
        );
    }

    private enum FaultPoint {
        // Read by the AsyncWindowJoin(Fast)Atom constructor (WindowJoinTimeFrameHelper build), after it
        // has adopted the owner/per-worker filters.
        ATOM(FaultMethod.SQL_AS_OF_JOIN_LOOK_AHEAD),
        // Raised by the slave factory the AsyncWindowJoinRecordCursor constructor reads its metadata
        // from. It runs last, so the frame sequence is live and only the factory ctor can release it.
        // CountingSlaveFactory raises it, so no configuration getter backs this one - hence NONE.
        CURSOR(FaultMethod.NONE),
        // Raised on the first slaveFactory.getMetadata() call inside the factory constructor,
        // before the atom is constructed.
        EARLY_METADATA(FaultMethod.NONE),
        // Read by the PageFrameSequence constructor, which owns the atom by then and closes it on its
        // own failure path.
        FRAME_SEQUENCE(FaultMethod.CIRCUIT_BREAKER_CONFIGURATION);

        private final FaultMethod faultMethod;

        FaultPoint(FaultMethod faultMethod) {
            this.faultMethod = faultMethod;
        }
    }

    /**
     * Implements {@link RecordCursorFactory} directly so {@link #close()} carries no idempotency
     * guard and a second close is observable.
     */
    private static class CountingFactory implements RecordCursorFactory {
        private final RecordCursorFactory delegate;
        int closeCount;

        private CountingFactory(RecordCursorFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public void close() {
            closeCount++;
            Misc.free(delegate);
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            return delegate.getCursor(executionContext);
        }

        @Override
        public RecordMetadata getMetadata() {
            return delegate.getMetadata();
        }

        @Override
        public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
            return delegate.getPageFrameCursor(executionContext, order);
        }

        @Override
        public int getScanDirection() {
            return delegate.getScanDirection();
        }

        @Override
        public TimeFrameCursor getTimeFrameCursor(SqlExecutionContext executionContext) throws SqlException {
            return delegate.getTimeFrameCursor(executionContext);
        }

        @Override
        public ConcurrentTimeFrameCursor newTimeFrameCursor() {
            return delegate.newTimeFrameCursor();
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return delegate.recordCursorSupportsRandomAccess();
        }

        @Override
        public boolean supportsConcurrentTimeFrameCursor() {
            return delegate.supportsConcurrentTimeFrameCursor();
        }

        @Override
        public boolean supportsPageFrameCursor() {
            return delegate.supportsPageFrameCursor();
        }

        @Override
        public boolean supportsTimeFrameCursor() {
            return delegate.supportsTimeFrameCursor();
        }

        @Override
        public void toPlan(PlanSink sink) {
            delegate.toPlan(sink);
        }
    }

    /**
     * Delegates to the real slave factory, counting {@code getMetadata()} calls and optionally throwing
     * on the n-th one. {@code AsyncWindowJoinRecordCursor}'s constructor makes the last such call,
     * while the factory constructor itself makes the first one before constructing the atom.
     */
    private static class CountingSlaveFactory extends CountingFactory {
        private final FaultPoint faultPoint;
        private final int throwOnCall;
        private int calls;

        private CountingSlaveFactory(RecordCursorFactory delegate, int throwOnCall, FaultPoint faultPoint) {
            super(delegate);
            this.throwOnCall = throwOnCall;
            this.faultPoint = faultPoint;
        }

        @Override
        public RecordMetadata getMetadata() {
            if (++calls == throwOnCall) {
                throw new FaultInjectedException(faultPoint);
            }
            return super.getMetadata();
        }
    }
}
