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

package io.questdb.test.cairo.sql.async;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.MessageBus;
import io.questdb.MessageBusImpl;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.PageFrameReduceDispatcher;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.cairo.sql.async.PageFrameReducer;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.UnorderedPageFrameReduceJob;
import io.questdb.cairo.sql.async.UnorderedPageFrameReduceTask;
import io.questdb.cairo.sql.async.UnorderedPageFrameReducer;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.FiberWalWaitQueue;
import io.questdb.mp.continuation.FiberWalWaitRegistration;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SourceRegistrationResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.std.LongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntFunction;
import java.util.function.Supplier;

public class PageFrameReduceDispatcherTest extends AbstractCairoTest {

    @Test
    public void testBatchFrameLimitRetainsMasterBoundary() throws Exception {
        assertBatchFrameLimit(false);
    }

    @Test
    public void testBatchFrameLimitSurvivesPreemption() throws Exception {
        assertBatchFrameLimit(true);
    }

    @Test
    public void testBatchOrderedBoundaryPollFailureCompletesOwnership() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException injected = new RuntimeException("injected ordered boundary poll failure");
            final FiberDispatchContext context = new FiberDispatchContext() {
            };
            final FiberCancellationSignal supplementalSignal = new FiberCancellationSignal();
            final AtomicBooleanCircuitBreaker circuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            circuitBreaker.setCancelledFlag(supplementalSignal);
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            final FiberRuntime runtime = controller.createRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicInteger callbackCount = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> callbackCount.incrementAndGet(),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreaker;
                }

                @Override
                public FiberDispatchContext getDispatchContext() {
                    return context;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1;
                }
            };
            controller.setCooperativePollAction(() -> {
                Assert.assertSame(frameSequence.getCancellationSignal(), SuspensionScope.getCancellationSignal());
                Assert.assertSame(supplementalSignal, SuspensionScope.getSupplementalCancellationSignal());
                throw injected;
            });
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            dispatcher.setBatchCheckRowsForTesting(0);
            try {
                for (int i = 0; i < 2; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i, false);
                    pubSeq.done(cursor);
                }

                Assert.assertFalse(dispatcher.consumeOrdered(-1, queue, subSeq, null));
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (runtime.getOutstandingTaskCount() > 0 && System.nanoTime() < deadline) {
                    runtime.drain(1);
                }

                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.drain(1));
                Assert.assertEquals(1, controller.getCooperativePollCount());
                Assert.assertEquals(1, controller.getMountCount());
                Assert.assertEquals(1, controller.getUnmountCount());
                Assert.assertEquals(1, callbackCount.get());
                Assert.assertEquals(1, subSeq.current());
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());
                Assert.assertFalse(frameSequence.isActive());
                Assert.assertTrue(queue.get(1).hasError());
                TestUtils.assertContains(queue.get(1).buildError().getMessage(), injected.getMessage());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testBatchRowBudgetCountsGroupedFrames() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicInteger reduced = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> Assert.assertEquals(reduced.getAndIncrement(), task.getFrameIndex()),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return frameIndex % 2 == 0 ? 250 : 750;
                }

                @Override
                public int getTaskFirstFrame(int taskIndex) {
                    return taskIndex * 2;
                }

                @Override
                public int getTaskFrameCount(int taskIndex) {
                    return 2;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                dispatcher.setBatchRowBudgetForTesting(1_000);
                for (int i = 0; i < 2; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i, false);
                    pubSeq.done(cursor);
                }

                // Both subframes fill the budget; the next grouped task must stay queued.
                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(2, reduced.get());
                Assert.assertEquals(0, subSeq.current());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());

                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(4, reduced.get());
                Assert.assertEquals(1, subSeq.current());
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testBatchRowBudgetStopsDrainAfterFirstFrame() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1_000;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                dispatcher.setBatchRowBudgetForTesting(1_000);
                for (int i = 0; i < 2; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i, false);
                    pubSeq.done(cursor);
                }

                // the first frame fills the budget, so the direct-mounted batch must not claim the second cursor
                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(0, subSeq.current());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());

                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(1, subSeq.current());
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());

                dispatcher.setBatchRowBudgetForTesting(0);
                Assert.assertEquals(configuration.getSqlPageFrameMaxRows(), dispatcher.getBatchRowBudget());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testBatchSwitchesDispatchContextBetweenOwners() throws Exception {
        assertMemoryLeak(() -> {
            final FiberDispatchContext contextA = new FiberDispatchContext() {
            };
            final FiberDispatchContext contextB = new FiberDispatchContext() {
            };
            final FiberCancellationSignal supplementalSignalA = new FiberCancellationSignal();
            final FiberCancellationSignal supplementalSignalB = new FiberCancellationSignal();
            final AtomicBooleanCircuitBreaker circuitBreakerA = new AtomicBooleanCircuitBreaker(engine);
            final AtomicBooleanCircuitBreaker circuitBreakerB = new AtomicBooleanCircuitBreaker(engine);
            circuitBreakerA.setCancelledFlag(supplementalSignalA);
            circuitBreakerB.setCancelledFlag(supplementalSignalB);
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            controller.setCooperativePollAction(() -> Assert.assertTrue(Fiber.yieldForDispatch()));
            final FiberRuntime runtime = controller.createRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    4
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicInteger callbackCount = new AtomicInteger();
            final AtomicReference<PageFrameSequence<?>> frameSequenceARef = new AtomicReference<>();
            final FiberCancellationSignal[] observedPrimarySignals = new FiberCancellationSignal[2];
            final FiberCancellationSignal[] observedSupplementalSignals = new FiberCancellationSignal[2];
            final PageFrameSequence<StatefulAtom> frameSequenceA = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> {
                        final PageFrameSequence<?> frameSequence = task.getFrameSequence();
                        final int index = frameSequence == frameSequenceARef.get() ? 0 : 1;
                        observedPrimarySignals[index] = SuspensionScope.getCancellationSignal();
                        observedSupplementalSignals[index] = SuspensionScope.getSupplementalCancellationSignal();
                        callbackCount.incrementAndGet();
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreakerA;
                }

                @Override
                public FiberDispatchContext getDispatchContext() {
                    return contextA;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1;
                }
            };
            final PageFrameSequence<StatefulAtom> frameSequenceB = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> {
                        final PageFrameSequence<?> frameSequence = task.getFrameSequence();
                        final int index = frameSequence == frameSequenceARef.get() ? 0 : 1;
                        observedPrimarySignals[index] = SuspensionScope.getCancellationSignal();
                        observedSupplementalSignals[index] = SuspensionScope.getSupplementalCancellationSignal();
                        callbackCount.incrementAndGet();
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreakerB;
                }

                @Override
                public FiberDispatchContext getDispatchContext() {
                    return contextB;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            dispatcher.setBatchCheckRowsForTesting(0);
            try {
                frameSequenceARef.set(frameSequenceA);
                long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequenceA, 0, false);
                pubSeq.done(cursor);
                cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequenceB, 0, false);
                pubSeq.done(cursor);
                cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequenceB, 0, false);
                pubSeq.done(cursor);

                Assert.assertFalse(dispatcher.consumeOrdered(-1, queue, subSeq, null));
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (runtime.getOutstandingTaskCount() > 0 && System.nanoTime() < deadline) {
                    runtime.drain(1);
                }

                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, controller.getCooperativePollCount());
                Assert.assertSame(contextB, controller.getPolledContext(0));
                Assert.assertEquals(3, controller.getMountCount());
                Assert.assertSame(contextA, controller.getMountedContext(0));
                Assert.assertSame(contextB, controller.getMountedContext(1));
                Assert.assertSame(contextB, controller.getMountedContext(2));
                Assert.assertEquals(3, controller.getUnmountCount());
                Assert.assertEquals(3, callbackCount.get());
                Assert.assertSame(frameSequenceA.getCancellationSignal(), observedPrimarySignals[0]);
                Assert.assertSame(frameSequenceB.getCancellationSignal(), observedPrimarySignals[1]);
                Assert.assertSame(supplementalSignalA, observedSupplementalSignals[0]);
                Assert.assertSame(supplementalSignalB, observedSupplementalSignals[1]);
                Assert.assertEquals(1, frameSequenceA.getReduceFinishedCounter().get());
                Assert.assertEquals(2, frameSequenceB.getReduceFinishedCounter().get());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequenceA);
                Misc.free(frameSequenceB);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testBatchSwitchesUnorderedCancellationScopeBetweenOwners() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicLong dispatchOwnerId = new AtomicLong(1);
            final FiberDispatchContext context = new FiberDispatchContext() {
                @Override
                public long getQueryRegistryOwnerId() {
                    return dispatchOwnerId.get();
                }
            };
            final FiberCancellationSignal supplementalSignalA = new FiberCancellationSignal();
            final FiberCancellationSignal supplementalSignalB = new FiberCancellationSignal();
            final AtomicBooleanCircuitBreaker circuitBreakerA = new AtomicBooleanCircuitBreaker(engine);
            final AtomicBooleanCircuitBreaker circuitBreakerB = new AtomicBooleanCircuitBreaker(engine);
            circuitBreakerA.setCancelledFlag(supplementalSignalA);
            circuitBreakerB.setCancelledFlag(supplementalSignalB);
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            controller.setCooperativePollAction(() -> Assert.assertTrue(Fiber.yieldForDispatch()));
            final FiberRuntime runtime = controller.createRuntime(1);
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    4
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicInteger callbackCount = new AtomicInteger();
            final AtomicReference<UnorderedPageFrameSequence<?>> frameSequenceARef = new AtomicReference<>();
            final FiberCancellationSignal[] observedPrimarySignals = new FiberCancellationSignal[2];
            final FiberCancellationSignal[] observedSupplementalSignals = new FiberCancellationSignal[2];
            final UnorderedPageFrameSequence<StatefulAtom> frameSequenceA = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, frameSequence, _) -> {
                        final int index = frameSequence == frameSequenceARef.get() ? 0 : 1;
                        observedPrimarySignals[index] = SuspensionScope.getCancellationSignal();
                        observedSupplementalSignals[index] = SuspensionScope.getSupplementalCancellationSignal();
                        callbackCount.incrementAndGet();
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreakerA;
                }

                @Override
                public FiberDispatchContext getDispatchContext() {
                    return context;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1;
                }
            };
            final UnorderedPageFrameSequence<StatefulAtom> frameSequenceB = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, frameSequence, _) -> {
                        final int index = frameSequence == frameSequenceARef.get() ? 0 : 1;
                        observedPrimarySignals[index] = SuspensionScope.getCancellationSignal();
                        observedSupplementalSignals[index] = SuspensionScope.getSupplementalCancellationSignal();
                        callbackCount.incrementAndGet();
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreakerB;
                }

                @Override
                public FiberDispatchContext getDispatchContext() {
                    dispatchOwnerId.set(2);
                    return context;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            dispatcher.setBatchCheckRowsForTesting(0);
            try {
                frameSequenceARef.set(frameSequenceA);
                long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequenceA, 0);
                pubSeq.done(cursor);
                cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequenceB, 0);
                pubSeq.done(cursor);
                cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequenceB, 0);
                pubSeq.done(cursor);

                Assert.assertFalse(dispatcher.consumeUnordered(-1, queue, subSeq, null));
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (runtime.getOutstandingTaskCount() > 0 && System.nanoTime() < deadline) {
                    runtime.drain(1);
                }

                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, controller.getCooperativePollCount());
                Assert.assertSame(context, controller.getPolledContext(0));
                Assert.assertEquals(2, controller.getPolledOwnerId(0));
                Assert.assertEquals(3, controller.getMountCount());
                Assert.assertSame(context, controller.getMountedContext(0));
                Assert.assertSame(context, controller.getMountedContext(1));
                Assert.assertSame(context, controller.getMountedContext(2));
                Assert.assertEquals(1, controller.getMountedOwnerId(0));
                Assert.assertEquals(2, controller.getMountedOwnerId(1));
                Assert.assertEquals(2, controller.getMountedOwnerId(2));
                Assert.assertEquals(3, controller.getUnmountCount());
                Assert.assertEquals(3, callbackCount.get());
                Assert.assertSame(frameSequenceA.getCancellationSignal(), observedPrimarySignals[0]);
                Assert.assertSame(frameSequenceB.getCancellationSignal(), observedPrimarySignals[1]);
                Assert.assertSame(supplementalSignalA, observedSupplementalSignals[0]);
                Assert.assertSame(supplementalSignalB, observedSupplementalSignals[1]);
                Assert.assertEquals(-1, frameSequenceA.getDoneLatch().getCount());
                Assert.assertEquals(-2, frameSequenceB.getDoneLatch().getCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequenceA);
                Misc.free(frameSequenceB);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testBatchUnorderedBoundaryPollFailureCompletesOwnership() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException injected = new RuntimeException("injected unordered boundary poll failure");
            final FiberDispatchContext context = new FiberDispatchContext() {
            };
            final FiberCancellationSignal supplementalSignal = new FiberCancellationSignal();
            final AtomicBooleanCircuitBreaker circuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            circuitBreaker.setCancelledFlag(supplementalSignal);
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            final FiberRuntime runtime = controller.createRuntime(1);
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicInteger callbackCount = new AtomicInteger();
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> callbackCount.incrementAndGet(),
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreaker;
                }

                @Override
                public FiberDispatchContext getDispatchContext() {
                    return context;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1;
                }
            };
            controller.setCooperativePollAction(() -> {
                Assert.assertSame(frameSequence.getCancellationSignal(), SuspensionScope.getCancellationSignal());
                Assert.assertSame(supplementalSignal, SuspensionScope.getSupplementalCancellationSignal());
                throw injected;
            });
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            dispatcher.setBatchCheckRowsForTesting(0);
            try {
                for (int i = 0; i < 2; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i);
                    pubSeq.done(cursor);
                }

                Assert.assertFalse(dispatcher.consumeUnordered(-1, queue, subSeq, null));
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (runtime.getOutstandingTaskCount() > 0 && System.nanoTime() < deadline) {
                    runtime.drain(1);
                }

                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.drain(1));
                Assert.assertEquals(1, controller.getCooperativePollCount());
                Assert.assertEquals(1, controller.getMountCount());
                Assert.assertEquals(1, controller.getUnmountCount());
                Assert.assertEquals(1, callbackCount.get());
                Assert.assertEquals(1, subSeq.current());
                Assert.assertEquals(-2, frameSequence.getDoneLatch().getCount());
                Assert.assertFalse(frameSequence.isActive());
                TestUtils.assertContains(frameSequence.buildError().getMessage(), injected.getMessage());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testBatchUnorderedRowCountFailureCompletesOwnership() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    if (frameIndex == 1) {
                        throw new IllegalStateException("row count failure");
                    }
                    return 1;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                for (int i = 0; i < 2; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i);
                    pubSeq.done(cursor);
                }

                Assert.assertFalse(dispatcher.consumeUnordered(0, queue, subSeq, null));
                Assert.assertEquals(-2, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testBlockingScopeDoesNotParkGlobalProgressWait() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final long observedProgress = dispatcher.getProgressVersion();
            final AtomicInteger waitReason = new AtomicInteger(Integer.MIN_VALUE);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask task = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    final SuspensionScope.Mode previousMode = SuspensionScope.enter(SuspensionScope.Mode.BLOCKING);
                    try {
                        waitReason.set(dispatcher.awaitProgress(observedProgress, null));
                    } finally {
                        SuspensionScope.restore(previousMode);
                    }
                    return true;
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertNull(failure.get());
                Assert.assertEquals(FiberWaitCoordinator.REASON_NONE, waitReason.get());
                Assert.assertTrue(task.isDone());
            } finally {
                dispatcher.beginQuiesce();
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testBlockingScopeDoesNotParkSequenceProgressWait() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final long observedSequenceProgress = frameSequence.getProgressVersion();
            final long observedGlobalProgress = dispatcher.getProgressVersion();
            final AtomicInteger waitReason = new AtomicInteger(Integer.MIN_VALUE);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask task = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    final SuspensionScope.Mode previousMode = SuspensionScope.enter(SuspensionScope.Mode.BLOCKING);
                    try {
                        waitReason.set(dispatcher.awaitProgress(
                                frameSequence,
                                observedSequenceProgress,
                                observedGlobalProgress,
                                null
                        ));
                    } finally {
                        SuspensionScope.restore(previousMode);
                    }
                    return true;
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertNull(failure.get());
                Assert.assertEquals(FiberWaitCoordinator.REASON_NONE, waitReason.get());
                Assert.assertTrue(task.isDone());
            } finally {
                dispatcher.beginQuiesce();
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testBrokenConnectionCancellationPreservesReason() throws Exception {
        assertMemoryLeak(() -> {
            final PageFrameSequence<StatefulAtom> orderedFrameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final UnorderedPageFrameSequence<StatefulAtom> unorderedFrameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            try {
                orderedFrameSequence.cancel(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION);
                orderedFrameSequence.cancel(SqlExecutionCircuitBreaker.STATE_TIMEOUT);
                assertBrokenConnection(orderedFrameSequence.buildInterruptionException());

                unorderedFrameSequence.cancel(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION);
                unorderedFrameSequence.cancel(SqlExecutionCircuitBreaker.STATE_TIMEOUT);
                assertBrokenConnection(unorderedFrameSequence.buildInterruptionException());
            } finally {
                Misc.free(orderedFrameSequence);
                Misc.free(unorderedFrameSequence);
            }
        });
    }

    @Test
    public void testBrokenConnectionFromReducerPreservesReason() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> orderedQueue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence orderedPubSeq = new MPSequence(orderedQueue.getCycle());
            final MCSequence orderedSubSeq = new MCSequence(orderedQueue.getCycle());
            orderedPubSeq.then(orderedSubSeq).then(orderedPubSeq);
            final PageFrameSequence<StatefulAtom> orderedFrameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        throw CairoException.queryDisconnected(42);
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final RingQueue<UnorderedPageFrameReduceTask> unorderedQueue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    1
            );
            final MPSequence unorderedPubSeq = new MPSequence(unorderedQueue.getCycle());
            final MCSequence unorderedSubSeq = new MCSequence(unorderedQueue.getCycle());
            unorderedPubSeq.then(unorderedSubSeq).then(unorderedPubSeq);
            final UnorderedPageFrameSequence<StatefulAtom> unorderedFrameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                        throw CairoException.queryDisconnected(43);
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                long cursor = orderedPubSeq.next();
                Assert.assertTrue(cursor > -1);
                orderedQueue.get(cursor).of(orderedFrameSequence, 0, false);
                orderedPubSeq.done(cursor);
                Assert.assertFalse(dispatcher.consumeOrdered(0, orderedQueue, orderedSubSeq, null));
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
                        orderedFrameSequence.getCancelReason()
                );
                assertBrokenConnection(orderedFrameSequence.buildInterruptionException());

                cursor = unorderedPubSeq.next();
                Assert.assertTrue(cursor > -1);
                unorderedQueue.get(cursor).of(unorderedFrameSequence, 0);
                unorderedPubSeq.done(cursor);
                Assert.assertFalse(dispatcher.consumeUnordered(0, unorderedQueue, unorderedSubSeq, null));
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
                        unorderedFrameSequence.getCancelReason()
                );
                assertBrokenConnection(unorderedFrameSequence.buildInterruptionException());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(orderedFrameSequence);
                Misc.free(unorderedFrameSequence);
                Misc.free(orderedQueue);
                Misc.free(unorderedQueue);
            }
        });
    }

    @Test
    public void testBusyBatchingFiberLeavesOrderedCursorUnclaimed() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final BlockingDoneMCSequence subSeq = new BlockingDoneMCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final Thread firstConsumer = new Thread(() -> {
                try {
                    if (dispatcher.consumeOrdered(0, queue, subSeq, null)) {
                        throw new AssertionError("first task was not consumed");
                    }
                } catch (Throwable th) {
                    failure.set(th);
                }
            });
            try {
                for (int i = 0; i < 2; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i, false);
                    pubSeq.done(cursor);
                }

                firstConsumer.start();
                Assert.assertTrue(subSeq.awaitDoneEntry());
                // the batching fiber is blocked inside its first frame's cursor release
                Assert.assertEquals(1, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());

                Assert.assertTrue(dispatcher.consumeOrdered(1, queue, subSeq, null));
                Assert.assertEquals(0, subSeq.current());

                subSeq.releaseDone();
                firstConsumer.join(5_000);
                Assert.assertFalse("first consumer did not return", firstConsumer.isAlive());
                Assert.assertNull(failure.get());

                // the released fiber consumed the second frame inside the same batch
                Assert.assertTrue(dispatcher.consumeOrdered(1, queue, subSeq, null));
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                subSeq.releaseDone();
                firstConsumer.join(5_000);
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testCloseUnregistersRuntimeListeners() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            try (PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            )) {
                Assert.assertEquals(1, runtime.getConfigurationListenerCountForTesting());
                Assert.assertEquals(1, runtime.getQuiesceListenerCountForTesting());

                dispatcher.close();

                Assert.assertEquals(0, runtime.getConfigurationListenerCountForTesting());
                Assert.assertEquals(0, runtime.getQuiesceListenerCountForTesting());
            } finally {
                close(runtime);
            }
        });
    }

    @Test
    public void testClosingOwnerWakesWhenForeignFrameAheadFinishes() throws Exception {
        assertOwnerWakesBehindForeignFrame(configuration, (dispatcher, ownerRuntime, queryRuntime, sequence, queue, reduceSubSeq, failure) -> {
            final FiberTask owner = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    try {
                        sequence.next();
                        Assert.fail("cancelled sequence returned a frame");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                    }
                    sequence.await();
                    return true;
                }
            };
            Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(owner));
            ownerRuntime.drain(8);
            Assert.assertEquals(2, sequence.getReduceFinishedCounter().get());
            sequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
            dispatcher.signalProgressForTesting(sequence);
            ownerRuntime.drain(8);
            return owner;
        });
    }

    // A completion-tracked sequence publishes frames ahead of the one next() waits for, without dispatch(). An owner
    // that can no longer park drops its dispatch context there too, so the reducers of those frames never wait for the
    // CPU grant the owner holds.
    @Test
    public void testDispatchAheadDropsContextOfOwnerThatCannotPark() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ahead AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final FiberDispatchContext context = new FiberDispatchContext() {
            };
            final RecordingFiberDispatchController ownerController = new RecordingFiberDispatchController();
            final RecordingFiberDispatchController reducerController = new RecordingFiberDispatchController();
            final FiberRuntime ownerRuntime = ownerController.createRuntime(1);
            final FiberRuntime dispatcherRuntime = reducerController.createRuntime(2);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final AtomicInteger collectedCount = new AtomicInteger();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            try (RecordCursorFactory factory = select("SELECT * FROM ahead")) {
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        try {
                            frameSequence.of(factory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                        } catch (SqlException e) {
                            throw new AssertionError(e);
                        }
                        frameSequence.prepareForDispatch();
                        Assert.assertSame(context, frameSequence.getDispatchContext());
                        final SuspensionScope.Mode previousMode = SuspensionScope.enter(SuspensionScope.Mode.BLOCKING);
                        try {
                            final long cursor = frameSequence.next();
                            Assert.assertTrue(cursor > -1);
                            frameSequence.collect(cursor, false);
                            collectedCount.incrementAndGet();
                        } finally {
                            SuspensionScope.restore(previousMode);
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask, context));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(2, frameSequence.getFrameCount());
                Assert.assertEquals(1, collectedCount.get());
                Assert.assertNull(frameSequence.getDispatchContext());

                final int shard = frameSequence.getShard();
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (frameSequence.getReduceFinishedCounter().get() < 2 && System.nanoTime() < deadline) {
                    dispatcher.consumeOrdered(
                            0,
                            engine.getMessageBus().getPageFrameReduceQueue(shard),
                            engine.getMessageBus().getPageFrameReduceSubSeq(shard),
                            null
                    );
                    dispatcherRuntime.drain(1);
                }
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());
                Assert.assertTrue(reducerController.getMountCount() > 0);
                for (int i = 0, n = reducerController.getMountCount(); i < n; i++) {
                    Assert.assertNull(reducerController.getMountedContext(i));
                }
                collectWithDeadline(frameSequence, collectedCount);
                frameSequence.await();
            } finally {
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(frameSequence);
                engine.getMessageBus().setPageFrameReduceDispatcher(null);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testDispatchLimitedOwnerWakesWhenForeignFrameAheadFinishes() throws Exception {
        final WorkStealingStrategy noStealStrategy = new WorkStealingStrategy() {
            @Override
            public WorkStealingStrategy of(AtomicInteger startedCounter) {
                return this;
            }

            @Override
            public boolean shouldSteal(int finishedCount) {
                return false;
            }
        };
        final FactoryProvider noStealProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                return noStealStrategy;
            }
        };
        final CairoConfiguration noStealConfiguration = new CairoConfigurationWrapper(configuration) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return noStealProvider;
            }
        };
        assertOwnerWakesBehindForeignFrame(noStealConfiguration, (dispatcher, ownerRuntime, queryRuntime, sequence, queue, reduceSubSeq, failure) -> {
            final FiberTask owner = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    int collectedCount = 0;
                    while (collectedCount < sequence.getFrameCount()) {
                        final long cursor = sequence.next(1, false);
                        if (cursor > -1) {
                            sequence.collect(cursor, false);
                            collectedCount++;
                        }
                    }
                    return true;
                }
            };
            Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(owner));
            ownerRuntime.drain(8);
            Assert.assertEquals(0, sequence.getReduceFinishedCounter().get());
            dispatcher.consumeOrdered(0, queue, reduceSubSeq, null);
            queryRuntime.drain(8);
            ownerRuntime.drain(8);
            Assert.assertEquals(1, sequence.getReduceFinishedCounter().get());
            return owner;
        });
    }

    @Test
    public void testDrainingOwnerWakesWhenForeignFrameAheadFinishes() throws Exception {
        assertOwnerWakesBehindForeignFrame(configuration, (dispatcher, ownerRuntime, queryRuntime, sequence, queue, reduceSubSeq, failure) -> {
            final FiberTask owner = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    int collectedCount = 0;
                    while (collectedCount < sequence.getFrameCount()) {
                        final long cursor = sequence.next();
                        if (cursor == -2) {
                            break;
                        }
                        if (cursor > -1) {
                            sequence.collect(cursor, false);
                            collectedCount++;
                        }
                    }
                    return true;
                }
            };
            Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(owner));
            ownerRuntime.drain(8);
            Assert.assertEquals(2, sequence.getReduceFinishedCounter().get());
            sequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
            dispatcher.signalProgressForTesting(sequence);
            ownerRuntime.drain(8);
            return owner;
        });
    }

    @Test
    public void testExecutionContextAwaitYieldsBehindSuspendedReducerWithoutDispatcher() throws Exception {
        assertExecutionContextAwaitReleasesCarrier(false);
    }

    @Test
    public void testExecutionContextAwaitsInFlightFrames() throws Exception {
        assertExecutionContextAwaitReleasesCarrier(true);
    }

    @Test
    public void testFiberTaskPoolLimitsFollowRuntimeConfiguration() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                Assert.assertEquals(1, dispatcher.getTaskCapacity());
                Assert.assertEquals(1, dispatcher.getTaskMaxRetainedCount());

                runtime.updateConfiguration(4, 2, 7);
                Assert.assertEquals(4, dispatcher.getTaskCapacity());
                Assert.assertEquals(2, dispatcher.getTaskMaxRetainedCount());

                runtime.updateConfiguration(1, 4, 3);
                Assert.assertEquals(1, dispatcher.getTaskCapacity());
                Assert.assertEquals(1, dispatcher.getTaskMaxRetainedCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testForeignFiberCrossJoinReadsCachedInnerSideOnce() throws Exception {
        // the copy of the filtered inner side fills on the first pass, so s publishes its only frame once
        assertForeignFiberCrossJoinCompletes(1);
    }

    @Test
    public void testForeignFiberCrossJoinRereadsInnerSideThroughQueue() throws Exception {
        // a join budget below the 2 rows of s makes the copy stream the inner side, which each of the 6 rows of t reads
        // again through the queue
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 8);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        assertForeignFiberCrossJoinCompletes(6);
    }

    @Test
    public void testForeignFiberHashJoinCompletesWhenProbeExceedsQueueCapacity() throws Exception {
        assertForeignFiberQueryCompletes(
                "SELECT t.k FROM t JOIN s ON s.k = t.k WHERE t.vt IS NULL AND s.ct = 'u'",
                """
                        SelectedRecord
                            Async Hash Join workers: 1
                              stages: 1
                              filter: null=vt
                                Probe
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                Build
                                  joinType: inner
                                  condition: s.k=t.k
                                  inputSwap: when the left input is smaller
                                  buildPayload: copied when the probe is large enough
                                  buildFilter: ct=u
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: s
                        """,
                "[2,5]",
                // One probe task for each of t's six partitions. The parallel hash join filters and
                // builds s's two rows on the query's own thread, so the build publishes no frame.
                6
        );
    }

    @Test
    public void testForeignFiberHashJoinPublishesEveryFrameAfterBuildSideStops() throws Exception {
        // The LIMIT stops the build side after its only frame. The filter frees the queue slot of a task once a thread
        // reduces it, so the probe side publishes all of its frames into the 4-slot queue: 1 frame of s and 6 of t.
        assertForeignFiberQueryCompletes(
                "SELECT t.k FROM t JOIN (SELECT k, ct FROM s WHERE ct = 'u' LIMIT 1) s ON s.k = t.k WHERE t.vt IS NULL",
                """
                        SelectedRecord
                            Hash Join Light
                              condition: s.k=t.k
                                Async Filter workers: 1
                                  filter: null=vt
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                Hash
                                    SelectedRecord
                                        Async Filter workers: 1
                                          limit: 1
                                          filter: ct=u
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: s
                        """,
                "[2]",
                7
        );
    }

    @Test
    public void testForeignFiberUnionAllCompletesWhenSecondHalfExceedsQueueCapacity() throws Exception {
        assertForeignFiberQueryCompletes(
                "SELECT k FROM s WHERE ct = 'u' UNION ALL SELECT k FROM t WHERE vt IS NULL",
                """
                        Union All
                            SelectedRecord
                                Async Filter workers: 1
                                  filter: ct=u
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: s
                            SelectedRecord
                                Async Filter workers: 1
                                  filter: null=vt
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                        """,
                "[2,5,1,2,3,4,5,6]",
                7
        );
    }

    @Test
    public void testForeignProgressBeforeWaitDoesNotGetLost() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameSequence<StatefulAtom> foreignFrameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final long observedProgress = frameSequence.getProgressVersion();
            final long observedShardProgress = dispatcher.getRingProgressVersion(frameSequence.getShard());
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask task = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertEquals(
                            FiberWaitCoordinator.REASON_PROGRESS,
                            dispatcher.awaitShardProgress(
                                    frameSequence,
                                    observedProgress,
                                    observedShardProgress,
                                    null
                            )
                    );
                    return true;
                }
            };
            try {
                dispatcher.signalProgressForTesting(foreignFrameSequence);
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertTrue(task.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(foreignFrameSequence);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testCollectingOwnerOnQueryFiberKeepsErrorType() throws Exception {
        assertOwnerOnQueryFiberReducesLocally(false, true);
    }

    @Test
    public void testCollectingOwnerOnQueryFiberReducesLocally() throws Exception {
        assertOwnerOnQueryFiberReducesLocally(false, false);
    }

    @Test
    public void testCompletionTrackedCloseParksUntilTaskInFlightIsReduced() throws Exception {
        assertCompletionTrackedOwnerWaitsForItsTask(true, true);
    }

    @Test
    public void testCompletionTrackedOwnerOnQueryFiberKeepsErrorType() throws Exception {
        assertOwnerOnQueryFiberReducesLocally(true, true);
    }

    @Test
    public void testCompletionTrackedOwnerOnQueryFiberReducesLocally() throws Exception {
        assertOwnerOnQueryFiberReducesLocally(true, false);
    }

    @Test
    public void testCompletionTrackedOwnerParksUntilItsTaskIsReduced() throws Exception {
        assertCompletionTrackedOwnerWaitsForItsTask(true, false);
    }

    @Test
    public void testCompletionTrackedLocalSlotFailureLetsOwnerClose() throws Exception {
        assertResultSlotFailureLeavesShardUsable(true);
    }

    @Test
    public void testCompletionTrackedOwnerStealsBesideBusyWorker() throws Exception {
        assertCompletionTrackedOwnerBesideBusyWorker(false);
    }

    @Test
    public void testCompletionTrackedOwnerYieldsWithoutDispatcher() throws Exception {
        assertCompletionTrackedOwnerWaitsForItsTask(false, false);
    }

    @Test
    public void testCompletionTrackedSlotFailureLeavesShardQueueFree() throws Exception {
        assertResultSlotFailureLeavesShardUsable(false);
    }

    // A worker that takes a completion-tracked task gives the task's queue slot up before the fiber it launches runs,
    // as an unordered task's does: the task reduces into its result slot. A reducer that waits for CPU then holds no
    // slot, which the queue would reuse only after it.
    @Test
    public void testCompletionTrackedTaskGivesItsSlotUpWhenTaken() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE tracked AS (SELECT x FROM long_sequence(3))", sqlExecutionContext);
            final MessageBus messageBus = engine.getMessageBus();
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberRuntime reduceRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, reduceRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            final MCSequence subSeq = messageBus.getPageFrameReduceSubSeq(0);
            final long firstCursor = messageBus.getPageFrameReducePubSeq(0).current() + 1;
            final AtomicBoolean isTaken = new AtomicBoolean();
            final AtomicLong availableIndex = new AtomicLong(-1);
            final AtomicBoolean isDetached = new AtomicBoolean();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger collectedCount = new AtomicInteger();
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            // Runs on the owner once it has published its tasks and before it steals any.
            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                if (taskIndex == 0 && isTaken.compareAndSet(false, true)) {
                    dispatcher.consumeOrdered(-1, messageBus.getPageFrameReduceQueue(0), subSeq, null);
                    availableIndex.set(subSeq.availableIndex(firstCursor));
                    isDetached.set(messageBus.getPageFrameReduceQueue(0).get(firstCursor).getFrameSequence() == null);
                }
            });
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = compiler.compile("tracked", sqlExecutionContext).getRecordCursorFactory()
            ) {
                frameSequence.of(factory, context, null, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        collectWithDeadline(frameSequence, collectedCount);
                        frameSequence.await();
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!ownerTask.isDone()) {
                    Assert.assertTrue(System.nanoTime() < deadline);
                    ownerRuntime.drain(1);
                    reduceRuntime.drain(1);
                }
                Assert.assertNull(failure.get());
                Assert.assertTrue(isTaken.get());
                Assert.assertEquals("the taken task's slot is free before its fiber runs", firstCursor, availableIndex.get());
                Assert.assertTrue(isDetached.get());
                Assert.assertEquals(3, collectedCount.get());
            } finally {
                PageFrameSequence.setReducedCheckHookForTesting(null);
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(reduceRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCompletionTrackedStoppedOwnerDrainsShardBesideBusyWorker() throws Exception {
        assertCompletionTrackedOwnerBesideBusyWorker(true);
    }

    @Test
    public void testFiberOwnerCancelledWhileForeignSlotBlocksCollect() throws Exception {
        assertFiberOwnerParksWhileForeignSlotBlocksCollect(true);
    }

    @Test
    public void testFiberOwnerParksWhileForeignSlotBlocksCollect() throws Exception {
        assertFiberOwnerParksWhileForeignSlotBlocksCollect(false);
    }

    @Test
    public void testForeignRuntimeFiberOwnerDispatchesInsteadOfLocalReduce() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            x,
                            x::varchar AS k,
                            timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts)
                    """);
            drainWalQueue();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberRuntime queryRuntime = new FiberRuntime(4);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    queryRuntime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final AtomicInteger rowCount = new AtomicInteger();
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile("SELECT * FROM tab WHERE x > 0", sqlExecutionContext).getRecordCursorFactory()
                ) {
                    TestUtils.assertFactoryInTree(factory, AsyncFilteredRecordCursorFactory.class);
                    final FiberTask ownerTask = new FiberTask() {
                        @Override
                        protected void onError(Throwable th) {
                            failure.set(th);
                        }

                        @Override
                        protected boolean runStep() {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    rowCount.incrementAndGet();
                                }
                            } catch (SqlException e) {
                                throw new AssertionError(e);
                            }
                            return true;
                        }
                    };

                    final int shardCount = engine.getMessageBus().getPageFrameReduceShardCount();
                    final LongList publicationCursors = new LongList(shardCount);
                    for (int shard = 0; shard < shardCount; shard++) {
                        publicationCursors.add(engine.getMessageBus().getPageFrameReducePubSeq(shard).current());
                    }

                    Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                    final long deadline = System.nanoTime() + 5_000_000_000L;
                    while (!ownerTask.isDone() && System.nanoTime() < deadline) {
                        ownerRuntime.drain(8);
                        for (int shard = 0; shard < shardCount; shard++) {
                            dispatcher.consumeOrdered(
                                    -1,
                                    engine.getMessageBus().getPageFrameReduceQueue(shard),
                                    engine.getMessageBus().getPageFrameReduceSubSeq(shard),
                                    null
                            );
                        }
                        queryRuntime.drain(8);
                    }

                    Assert.assertTrue(ownerTask.isDone());
                    Assert.assertNull(failure.get());
                    Assert.assertEquals(1000, rowCount.get());
                    // a foreign-runtime fiber owner publishes into the dispatcher's queue;
                    // the same-runtime twin asserts the inverse (publication cursors frozen)
                    boolean hasPublishedFrame = false;
                    for (int shard = 0; shard < shardCount; shard++) {
                        hasPublishedFrame |= engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                                > publicationCursors.getQuick(shard);
                    }
                    Assert.assertTrue(hasPublishedFrame);
                    Assert.assertEquals(0, ownerRuntime.getOutstandingTaskCount());
                    Assert.assertEquals(0, queryRuntime.getOutstandingTaskCount());
                }
            } finally {
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testForeignRuntimeOwnerCanPublish() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertTrue(dispatcher.tryAcquirePublication());
                    dispatcher.releasePublication();
                    return true;
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));

                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(0, ownerRuntime.getOutstandingTaskCount());
            } finally {
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
            }
        });
    }

    // An owner that gets no helper permit for a task leaves the task unstaged: the helper that ends the task before it
    // in its lane would take a staged task and reduce it without a permit. With one lane and one permit, the owner
    // publishes task 0 and cannot stage task 1; it publishes each next task once a helper has ended the task before it.
    @Test
    public void testHelperPermitRefusalLeavesTaskUnstaged() throws Exception {
        assertOrderedHelperPermits(1, 1, 0, 1, 3);
    }

    // A task that the owner could not publish gives its helper permit back. Otherwise the permit stays taken while no
    // helper holds the task, and the next try to publish the task takes another one, which nothing gives back. With
    // room in the shard's queue for task 0 only, task 1 takes a permit and fails to publish until helpers make room.
    @Test
    public void testHelperPermitReturnsWhenPublishFails() throws Exception {
        assertOrderedHelperPermits(0, 4, 3, 2, 4);
    }

    // A frame that the owner could not queue gives its helper permit back before the owner reduces the frame itself, or
    // the permit stays taken for good. The unordered queue has room for frame 0 only, so the owner, under a CPU limit
    // that stops it from stealing, takes a permit for each of frames 1 and 2, and reduces each itself once the queue
    // refuses it.
    @Test
    public void testHelperPermitReturnsWhenUnorderedQueueIsFull() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE unordered_permits AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(3)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final MessageBusImpl messageBus = new MessageBusImpl(new CairoConfigurationWrapper(configuration) {
                @Override
                public int getUnorderedPageFrameReduceQueueCapacity() {
                    return 4;
                }
            });
            final FiberRuntime ownerRuntime = new RecordingFiberDispatchController().createRuntime(1);
            // A helper that goes on from another query's task to the owner's switches to the owner's dispatch context,
            // which takes a runtime with a dispatch controller.
            final FiberRuntime reduceRuntime = new RecordingFiberDispatchController().createRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, reduceRuntime);
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            final RingQueue<UnorderedPageFrameReduceTask> queue = messageBus.getUnorderedPageFrameReduceQueue();
            final MPSequence pubSeq = messageBus.getUnorderedPageFrameReducePubSeq();
            final MCSequence subSeq = messageBus.getUnorderedPageFrameReduceSubSeq();
            final HelperPermitContext context = new HelperPermitContext(4, true);
            final IntList helperFrames = new IntList();
            final IntList ownerFrames = new IntList();
            final IntList unpermittedFrames = new IntList();
            final UnorderedPageFrameSequence<StatefulAtom> ownerSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, frameIndex, _, _, _) -> recordReducer(
                            ownerRuntime,
                            context,
                            frameIndex,
                            ownerFrames,
                            helperFrames,
                            unpermittedFrames
                    ),
                    1
            );
            final AtomicInteger foreignReduceCount = new AtomicInteger();
            final UnorderedPageFrameSequence<StatefulAtom> foreignSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> foreignReduceCount.incrementAndGet(),
                    1
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            try (
                    RecordCursorFactory ownerFactory = select("SELECT * FROM unordered_permits");
                    RecordCursorFactory foreignFactory = select("SELECT * FROM unordered_permits")
            ) {
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        // The sequence takes its helper permits from the dispatch context of the Fiber that opens it.
                        try {
                            ownerSequence.of(ownerFactory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                        } catch (SqlException e) {
                            throw new AssertionError(e);
                        }
                        ownerSequence.prepareForDispatch();
                        ownerSequence.dispatchAndAwait();
                        return true;
                    }
                };
                foreignSequence.of(foreignFactory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                foreignSequence.prepareForDispatch();
                final int foreignTaskCount = queue.getCycle() - 1;
                for (int i = 0; i < foreignTaskCount; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(foreignSequence, 0);
                    pubSeq.done(cursor);
                }
                final long publishedBefore = pubSeq.current();
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask, context));
                try {
                    runUntilParked(ownerRuntime, ownerTask);
                    Assert.assertNull(failure.get());
                    Assert.assertEquals("the owner queued frame 0 only", 1, pubSeq.current() - publishedBefore);
                    Assert.assertEquals("[1,2]", ownerFrames.toString());
                    Assert.assertEquals(
                            "a frame that the owner reduced kept its helper permit",
                            1,
                            context.heldCount.get()
                    );
                    Assert.assertEquals(3, context.grantedCount.get());
                } finally {
                    // Ends the query after a failed assertion too, which closing the sequence would hide otherwise.
                    runOwnerBehindHelpers(
                            ownerRuntime,
                            ownerTask,
                            reduceRuntime,
                            () -> dispatcher.consumeUnordered(-1, queue, subSeq, null)
                    );
                }
                Assert.assertTrue("the owner did not finish", ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(
                        "a helper reduced a frame without a helper permit",
                        "[]",
                        unpermittedFrames.toString()
                );
                Assert.assertEquals("[0]", helperFrames.toString());
                Assert.assertEquals("[1,2]", ownerFrames.toString());
                Assert.assertEquals(foreignTaskCount, foreignReduceCount.get());
                Assert.assertEquals(0, context.heldCount.get());
                Assert.assertEquals(0, context.overReleaseCount.get());
                Assert.assertEquals(3, context.grantedCount.get());
            } finally {
                close(ownerRuntime);
                close(reduceRuntime);
                Misc.free(dispatcher);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(messageBus);
            }
        });
    }

    // A context whose work can wait for CPU hands a task to helpers only with a permit, on every path that publishes
    // tasks: page frames, the lanes of a stream GROUP BY and an unordered GROUP BY. The owner reduces the tasks it gets no
    // permit for, and every permit comes back, when the query fails too.
    @Test
    public void testHelperPermitsBoundTasksThatHelpersHold() throws Exception {
        assertHelperPermitsOnEachPath(permitLimit -> new HelperPermitContext(permitLimit, true));
    }

    // A limit that comes and goes while the owner hands tasks out leaves every permit given back exactly once: a task
    // takes one only while the work is limited, and the task that took one gives it back.
    @Test
    public void testHelperPermitsStayBalancedWhileLimitComesAndGoes() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final ObjList<HelperPermitContext> contexts = new ObjList<>();
        assertHelperPermitsOnEachPath(permitLimit -> {
            final HelperPermitContext context = new HelperPermitContext(permitLimit, false, rnd);
            contexts.add(context);
            return context;
        });
        int acquireCount = 0;
        for (int i = 0, n = contexts.size(); i < n; i++) {
            acquireCount += contexts.getQuick(i).acquireCount.get();
        }
        Assert.assertTrue("no task was handed out under the limit", acquireCount > 0);
    }

    @Test
    public void testInterruptionFromReducerOverridesNormalEarlyExit() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final FiberCancellationSignal queryCancellationSignal = new FiberCancellationSignal();
            final AtomicBooleanCircuitBreaker circuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            circuitBreaker.setCancelledFlag(
                    queryCancellationSignal,
                    queryCancellationSignal.getGeneration()
            );
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        final int reason = parkWithCancellation(waitQueue);
                        if (reason == FiberWaitCoordinator.REASON_CANCEL) {
                            throw CairoException.queryCancelled();
                        }
                        if (reason != FiberWaitCoordinator.REASON_WAL) {
                            throw new IllegalStateException("unexpected wait reason [reason=" + reason + ']');
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreaker;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0, false);
                pubSeq.done(cursor);

                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                Assert.assertEquals(0, runtime.drain(1));
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, frameSequence.getCancelReason());

                circuitBreaker.cancel();
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_CANCELLED,
                        frameSequence.getCancelReason()
                );
                Assert.assertTrue(queue.get(cursor).isCancelled());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
            } finally {
                waitQueue.fire(1, false);
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testInterruptionOverridesNormalEarlyExit() throws Exception {
        assertMemoryLeak(() -> {
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            try {
                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_OK,
                        frameSequence.getCancelReason()
                );
                Assert.assertFalse(frameSequence.getCancellationSignal().get());

                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION);
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
                        frameSequence.getCancelReason()
                );
                assertBrokenConnection(frameSequence.buildInterruptionException());
            } finally {
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testLimitWhileOwnerStealsStopsItsSteals() throws Exception {
        assertLimitedOwnerLeavesForeignFrames(false, true);
    }

    @Test
    public void testLimitedOwnerLeavesForeignFramesToWorkers() throws Exception {
        assertLimitedOwnerLeavesForeignFrames(false, false);
    }

    @Test
    public void testLocalLimitedOwnerReducesItsFramesWithoutStealing() throws Exception {
        assertLimitedOwnerLeavesForeignFrames(true, false);
    }

    @Test
    public void testNormalEarlyExitDoesNotCancelParkedReducer() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> park(waitQueue),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0, false);
                pubSeq.done(cursor);

                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                Assert.assertEquals(0, runtime.drain(1));
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                waitQueue.fire(1, false);
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, frameSequence.getCancelReason());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
            } finally {
                waitQueue.fire(1, false);
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedCompletionWakesProgressWaiter() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> park(waitQueue),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    final long observedProgress = frameSequence.getProgressVersion();
                    final long observedGlobalProgress = dispatcher.getProgressVersion();
                    while (true) {
                        final int reason = dispatcher.awaitProgress(
                                frameSequence,
                                observedProgress,
                                observedGlobalProgress,
                                null
                        );
                        if (reason == FiberWaitCoordinator.REASON_PROGRESS) {
                            return true;
                        }
                        if (reason != FiberWaitCoordinator.REASON_TIMER) {
                            throw new IllegalStateException("unexpected progress wait reason [reason=" + reason + ']');
                        }
                    }
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0, false);
                pubSeq.done(cursor);

                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(1, dispatcherRuntime.getParkedFiberCount());
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertFalse(ownerTask.isDone());
                Assert.assertEquals(1, ownerRuntime.getOutstandingTaskCount());

                waitQueue.fire(1, false);
                Assert.assertEquals(1, dispatcherRuntime.drain(1));
                Assert.assertEquals(1, ownerRuntime.drain(1));

                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(0, ownerRuntime.getOutstandingTaskCount());
            } finally {
                waitQueue.fire(1, false);
                dispatcherRuntime.drain(1);
                ownerRuntime.drain(1);
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedFrameStolenByLimitedOwnerDoesNotSuspend() throws Exception {
        assertOrderedStolenFrameMode(true, true, false);
        assertOrderedStolenFrameMode(true, false, true);
        assertOrderedStolenFrameMode(false, true, true);
    }

    @Test
    public void testOrderedLaunchFailureTransfersFiberAndTaskOwnership() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> failedFrameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameSequence<StatefulAtom> replacementFrameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    runOrdered(dispatcher, failedFrameSequence, pubSeq, queue, subSeq);
                    return true;
                }
            };
            try {
                dispatcherRuntime.setRunQueueDepthForTesting(dispatcherRuntime.getRunQueueCapacity());
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));

                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNotNull(failure.get());
                TestUtils.assertContains(
                        failure.get().getMessage(),
                        "page frame fiber launch failed [result=TERMINAL]"
                );
                Assert.assertEquals(0, dispatcherRuntime.getOutstandingTaskCount());
                Assert.assertEquals(1, dispatcherRuntime.getCreatedFiberCount());
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());

                dispatcherRuntime.setRunQueueDepthForTesting(0);
                runOrdered(dispatcher, replacementFrameSequence, pubSeq, queue, subSeq);
                Assert.assertEquals(0, dispatcherRuntime.getOutstandingTaskCount());
                Assert.assertEquals(1, dispatcherRuntime.getCreatedFiberCount());
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(1, replacementFrameSequence.getReduceFinishedCounter().get());
            } finally {
                dispatcherRuntime.setRunQueueDepthForTesting(0);
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
                Misc.free(failedFrameSequence);
                Misc.free(replacementFrameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedNonIdleFiberTaskIsRetiredBeforeReuse() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());

                dispatcher.setFreeTaskScheduleStateForTesting(FiberTask.STATE_IDLE, FiberTask.STATE_OWNED);
                try {
                    runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                    Assert.fail("expected non-idle task launch failure");
                } catch (IllegalStateException e) {
                    TestUtils.assertContains(
                            e.getMessage(),
                            "page frame fiber launch failed [result=ALREADY_OWNED]"
                    );
                }
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());

                runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(3, frameSequence.getReduceFinishedCounter().get());

                dispatcher.close();
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedOwnerInlinePreservesReducerError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ordered_error AS (SELECT x FROM long_sequence(1))");
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        throw CairoException.nonCritical().put("ordered reducer failure");
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            try (RecordCursorFactory factory = select("SELECT * FROM ordered_error")) {
                frameSequence.of(
                        factory,
                        sqlExecutionContext,
                        new SCSequence(),
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                frameSequence.prepareForDispatch();
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        ownerFailure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        final long cursor = frameSequence.next();
                        if (cursor < 0) {
                            throw new AssertionError("ordered result task is unavailable");
                        }
                        final PageFrameReduceTask task = frameSequence.getTask(cursor);
                        try {
                            if (!task.hasError()) {
                                throw new AssertionError("ordered reducer error is unavailable");
                            }
                            throw task.buildError();
                        } finally {
                            frameSequence.collect(cursor, false);
                        }
                    }
                };

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertTrue(ownerFailure.get() instanceof CairoException);
                TestUtils.assertContains(ownerFailure.get().getMessage(), "ordered reducer failure");
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(0, dispatcherRuntime.getOutstandingTaskCount());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
            } finally {
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testOrderedOwnerInlinePreservesWinningSequenceCancellation() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> ownerSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameSequence<StatefulAtom> foreignSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        final int reason = parkWithCancellation(waitQueue);
                        if (reason != FiberWaitCoordinator.REASON_CANCEL) {
                            throw new IllegalStateException("unexpected wait reason [reason=" + reason + ']');
                        }
                        throw CairoException.queryCancelled();
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertFalse(PageFrameReduceJob.consumeQueue(
                            queue,
                            subSeq,
                            record,
                            circuitBreaker,
                            ownerSequence
                    ));
                    return true;
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(foreignSequence, 0, false);
                pubSeq.done(cursor);

                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertFalse(ownerTask.isDone());
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                foreignSequence.cancel(SqlExecutionCircuitBreaker.STATE_TIMEOUT);
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertFalse(queue.get(cursor).hasError());
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_TIMEOUT,
                        foreignSequence.getCancelReason()
                );
                Assert.assertEquals(1, foreignSequence.getReduceFinishedCounter().get());
            } finally {
                waitQueue.fire(1, false);
                close(runtime);
                Misc.free(circuitBreaker);
                Misc.free(record);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedOwnerInlineReleasesPublicationBeforeSuspend() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ordered_publication AS (SELECT x FROM long_sequence(1))");
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberWalWaitQueue dispatcherWaitQueue = new FiberWalWaitQueue();
            final FiberWalWaitQueue reducerWaitQueue = new FiberWalWaitQueue();
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> park(reducerWaitQueue),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
            try (RecordCursorFactory factory = select("SELECT * FROM ordered_publication")) {
                frameSequence.of(
                        factory,
                        sqlExecutionContext,
                        new SCSequence(),
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                frameSequence.prepareForDispatch();
                final FiberTask blockerTask = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        park(dispatcherWaitQueue);
                        return true;
                    }
                };
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        ownerFailure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        final long cursor = frameSequence.next();
                        if (cursor > -1) {
                            frameSequence.collect(cursor, false);
                        }
                        return true;
                    }
                };

                Assert.assertSame(LaunchResult.LAUNCHED, dispatcherRuntime.launch(blockerTask));
                Assert.assertEquals(1, dispatcherRuntime.drain(1));
                Assert.assertEquals(1, dispatcherRuntime.getParkedFiberCount());

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(0, frameSequence.getReduceFinishedCounter().get());

                Assert.assertTrue(dispatcher.tryAcquirePublication());
                dispatcher.releasePublication();

                reducerWaitQueue.fire(1, false);
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(ownerFailure.get());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());

                dispatcherWaitQueue.fire(1, false);
                Assert.assertEquals(1, dispatcherRuntime.drain(1));
            } finally {
                dispatcherWaitQueue.fire(1, false);
                reducerWaitQueue.fire(1, false);
                dispatcherRuntime.drain(8);
                close(dispatcherRuntime);
                ownerRuntime.drain(8);
                close(ownerRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testOrderedOwnerInlineStealsForeignTaskAcrossSuspend() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicReference<Fiber> ownerFiber = new AtomicReference<>();
            final AtomicReference<Fiber> reducerFiber = new AtomicReference<>();
            final AtomicReference<PageFrameSequence<?>> stealingSequence = new AtomicReference<>();
            final PageFrameSequence<StatefulAtom> ownerSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameSequence<StatefulAtom> foreignSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, stealingFrameSequence) -> {
                        reducerFiber.set(Fiber.current());
                        stealingSequence.set(stealingFrameSequence);
                        park(waitQueue);
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    ownerFiber.set(Fiber.current());
                    Assert.assertFalse(PageFrameReduceJob.consumeQueue(
                            queue,
                            subSeq,
                            record,
                            circuitBreaker,
                            ownerSequence
                    ));
                    return true;
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(foreignSequence, 0, false);
                pubSeq.done(cursor);

                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertFalse(ownerTask.isDone());
                Assert.assertEquals(1, runtime.getParkedFiberCount());
                Assert.assertEquals(0, foreignSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(-1, pubSeq.next());

                waitQueue.fire(1, false);
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertSame(ownerFiber.get(), reducerFiber.get());
                Assert.assertSame(ownerSequence, stealingSequence.get());
                Assert.assertEquals(1, foreignSequence.getReduceFinishedCounter().get());
            } finally {
                waitQueue.fire(1, false);
                close(runtime);
                Misc.free(circuitBreaker);
                Misc.free(record);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedOwnerInlineUsesForeignCancellationScope() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final FiberCancellationSignal foreignCancellation = new FiberCancellationSignal();
            final FiberCancellationSignal ownerCancellation = new FiberCancellationSignal();
            final AtomicBooleanCircuitBreaker foreignCircuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            foreignCircuitBreaker.setCancelledFlag(foreignCancellation, foreignCancellation.getGeneration());
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> ownerSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameSequence<StatefulAtom> foreignSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        final int reason = parkWithCancellation(waitQueue);
                        if (reason == FiberWaitCoordinator.REASON_CANCEL) {
                            throw CairoException.queryCancelled();
                        }
                        if (reason != FiberWaitCoordinator.REASON_WAL) {
                            throw new IllegalStateException("unexpected wait reason [reason=" + reason + ']');
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return foreignCircuitBreaker;
                }
            };
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicReference<FiberCancellationSignal> restoredCancellation = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                public FiberCancellationSignal getCancellationSignal() {
                    return ownerCancellation;
                }

                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertFalse(PageFrameReduceJob.consumeQueue(
                            queue,
                            subSeq,
                            record,
                            circuitBreaker,
                            ownerSequence
                    ));
                    restoredCancellation.set(SuspensionScope.getCancellationSignal());
                    return true;
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(foreignSequence, 0, false);
                pubSeq.done(cursor);

                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                ownerCancellation.cancel();
                Assert.assertEquals(0, runtime.drain(1));
                Assert.assertFalse(ownerTask.isDone());

                foreignCancellation.cancel();
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertSame(ownerCancellation, restoredCancellation.get());
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_CANCELLED,
                        foreignSequence.getCancelReason()
                );
                Assert.assertEquals(1, foreignSequence.getReduceFinishedCounter().get());
                Assert.assertTrue(queue.get(0).hasError());
            } finally {
                waitQueue.fire(1, false);
                close(runtime);
                Misc.free(circuitBreaker);
                Misc.free(record);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedOwnerParksBehindSuspendedReducer() throws Exception {
        assertOrderedOwnerReleasesCarrier(true);
    }

    @Test
    public void testOrderedOwnerYieldsBehindSuspendedReducerWithoutDispatcher() throws Exception {
        assertOrderedOwnerReleasesCarrier(false);
    }

    @Test
    public void testOrderedOwnersWakeWhenForeignFrameAheadFinishes() throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, TimeUnit.HOURS.toMillis(1));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE suspended AS (SELECT x FROM long_sequence(1))");
            execute("""
                    CREATE TABLE waiting AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) AS ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalQueue();

            final int waitingOwnerCount = 3;
            final FiberRuntime ownerRuntime = new FiberRuntime(waitingOwnerCount + 1);
            final FiberRuntime queryRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    queryRuntime
            );
            final PageFrameReduceDispatcher previousDispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final FiberWalWaitQueue consumerQueue = new FiberWalWaitQueue();
            final AtomicBoolean isFirstReduce = new AtomicBoolean(true);
            final PageFrameSequence<StatefulAtom> suspendedSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        if (isFirstReduce.compareAndSet(true, false)) {
                            park(waitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final ObjList<PageFrameSequence<StatefulAtom>> waitingSequences = new ObjList<>();
            final ObjList<RecordCursorFactory> waitingFactories = new ObjList<>();
            final FiberTask[] waitingOwners = new FiberTask[waitingOwnerCount];
            final AtomicInteger[] waitingCollectedCounts = new AtomicInteger[waitingOwnerCount];
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger suspendedCollectedCount = new AtomicInteger();
            final FiberTask suspendedOwner = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    long cursor;
                    while ((cursor = suspendedSequence.next()) == -1) {
                        Os.pause();
                    }
                    park(consumerQueue);
                    suspendedSequence.collect(cursor, false);
                    suspendedCollectedCount.incrementAndGet();
                    return true;
                }
            };
            try (RecordCursorFactory suspendedFactory = select("SELECT * FROM suspended")) {
                sqlExecutionContext.getAsyncRandom().reset(42, 42);
                suspendedSequence.of(suspendedFactory, sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                suspendedSequence.prepareForDispatch();
                Assert.assertEquals(1, suspendedSequence.getFrameCount());
                for (int i = 0; i < waitingOwnerCount; i++) {
                    final PageFrameSequence<StatefulAtom> waitingSequence = new PageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (_, _, _, _, _) -> {
                            },
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                            1,
                            PageFrameReduceTask.TYPE_FILTER
                    );
                    waitingSequences.add(waitingSequence);
                    waitingFactories.add(select("SELECT * FROM waiting"));
                    sqlExecutionContext.getAsyncRandom().reset(42, 42);
                    waitingSequence.of(waitingFactories.getLast(), sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                    waitingSequence.prepareForDispatch();
                    Assert.assertEquals(suspendedSequence.getShard(), waitingSequence.getShard());
                    Assert.assertEquals(2, waitingSequence.getFrameCount());
                    waitingCollectedCounts[i] = new AtomicInteger();
                    waitingOwners[i] = newCollectingTask(waitingSequence, waitingCollectedCounts[i], failure);
                }
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(suspendedOwner));
                    ownerRuntime.drain(8);
                    Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());

                    for (int i = 0; i < waitingOwnerCount; i++) {
                        Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(waitingOwners[i]));
                        ownerRuntime.drain(8);
                        Assert.assertEquals(i + 2, ownerRuntime.getParkedFiberCount());
                        Assert.assertEquals(2, waitingSequences.getQuick(i).getReduceFinishedCounter().get());
                        Assert.assertEquals(0, waitingCollectedCounts[i].get());
                    }

                    waitQueue.fire(1, false);
                    int drainedCount;
                    do {
                        drainedCount = ownerRuntime.drain(8);
                    } while (drainedCount > 0);
                    Assert.assertNull(failure.get());
                    Assert.assertEquals(0, suspendedCollectedCount.get());
                    for (int i = 0; i < waitingOwnerCount; i++) {
                        Assert.assertTrue("owner " + i + " behind the finished frame was not woken", waitingOwners[i].isDone());
                        Assert.assertEquals(2, waitingCollectedCounts[i].get());
                    }
                } finally {
                    waitQueue.fire(1, false);
                    final long deadline = System.nanoTime() + 5_000_000_000L;
                    boolean isPending = true;
                    while (isPending && System.nanoTime() < deadline) {
                        consumerQueue.fire(1, false);
                        isPending = !suspendedOwner.isDone();
                        for (int i = 0; i < waitingSequences.size(); i++) {
                            dispatcher.signalProgressForTesting(waitingSequences.getQuick(i));
                            isPending |= !waitingOwners[i].isDone();
                        }
                        ownerRuntime.drain(8);
                    }
                }
                Assert.assertEquals(1, suspendedCollectedCount.get());
            } finally {
                engine.getMessageBus().setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.freeObjList(waitingSequences);
                Misc.freeObjList(waitingFactories);
                Misc.free(suspendedSequence);
            }
        });
    }

    @Test
    public void testOrderedProducerDoesNotEnterTaskPoolMonitor() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final ClaimNotifyingMCSequence subSeq = new ClaimNotifyingMCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final CountDownLatch consumerDone = new CountDownLatch(1);
            final Thread consumer = new Thread(() -> {
                try {
                    Assert.assertFalse(dispatcher.consumeOrdered(-1, queue, subSeq, null));
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    consumerDone.countDown();
                }
            });
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0, false);
                pubSeq.done(cursor);

                dispatcher.runWithTaskPoolLockedForTesting(() -> {
                    consumer.start();
                    try {
                        Assert.assertTrue("consumer did not claim the cursor", subSeq.awaitClaim());
                        Assert.assertTrue(
                                "ordered producer entered the task-pool monitor after claiming the cursor",
                                consumerDone.await(5, TimeUnit.SECONDS)
                        );
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                });
                consumer.join(5_000);
                Assert.assertFalse("consumer did not return", consumer.isAlive());
                Assert.assertNull(failure.get());
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
            } finally {
                consumer.join(5_000);
                runtime.drain(8);
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedQuiescingLaunchCleanupSurvivesCancellationFailure() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle()) {
                private boolean hasStartedQuiesce;

                @Override
                public long next() {
                    final long cursor = super.next();
                    if (cursor > -1 && !hasStartedQuiesce) {
                        hasStartedQuiesce = true;
                        runtime.beginQuiesce();
                    }
                    return cursor;
                }
            };
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public void cancel(int reason) {
                    super.cancel(reason);
                    throw new IllegalStateException("forced cancellation callback failure");
                }

                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                try {
                    runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                    Assert.fail("expected cancellation callback failure");
                } catch (IllegalStateException e) {
                    TestUtils.assertContains(e.getMessage(), "forced cancellation callback failure");
                }

                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, runtime.getCreatedFiberCount());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
                dispatcher.close();
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedStoppedSequenceSkipsUndispatchedFramesOnQuiesce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ordered_stop AS (SELECT x FROM long_sequence(1))");
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            try (RecordCursorFactory factory = select("SELECT * FROM ordered_stop")) {
                frameSequence.of(
                        factory,
                        sqlExecutionContext,
                        new SCSequence(),
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                frameSequence.prepareForDispatch();
                Assert.assertTrue(frameSequence.getFrameCount() > 0);

                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                runtime.beginQuiesce();

                Assert.assertEquals(-2, frameSequence.next());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testOrderedTaskCreationFailureCompletesOwnership() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final RuntimeException injected = new RuntimeException("injected page-frame task creation failure");
            try {
                circuitBreakerConfiguration = failingCircuitBreakerConfiguration(injected);
                try {
                    runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                    Assert.fail("expected injected task creation failure");
                } catch (RuntimeException th) {
                    Assert.assertSame(injected, th);
                } finally {
                    circuitBreakerConfiguration = null;
                }

                Assert.assertEquals(0, subSeq.current());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                final Fiber fiber = runtime.tryReserveFiber();
                Assert.assertNotNull(fiber);
                runtime.releaseReservedFiber(fiber, fiber.getReservationEpoch());

                runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());
            } finally {
                circuitBreakerConfiguration = null;
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedTaskFiberRetentionLimitBoundsPool() throws Exception {
        assertMemoryLeak(() -> {
            final int taskCount = 4;
            final FiberRuntime runtime = new FiberRuntime(taskCount, taskCount);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    taskCount
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> park(waitQueue),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                for (int i = 0; i < taskCount; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i, false);
                    pubSeq.done(cursor);
                }
                for (int i = 0; i < taskCount; i++) {
                    Assert.assertFalse(dispatcher.consumeOrdered(i, queue, subSeq, null));
                    Assert.assertEquals(i + 1, runtime.getParkedFiberCount());
                }
                Assert.assertEquals(taskCount, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(taskCount, runtime.getParkedFiberCount());

                runtime.updateConfiguration(2, 1, 64);
                Assert.assertEquals(2, dispatcher.getTaskCapacity());
                Assert.assertEquals(1, dispatcher.getTaskMaxRetainedCount());
                Assert.assertEquals(taskCount, dispatcher.getCreatedTaskCount());

                waitQueue.fire(1, false);
                Assert.assertEquals(taskCount, runtime.drain(taskCount));
                Assert.assertEquals(taskCount - 1, runtime.drain(taskCount));

                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(taskCount, runtime.getCreatedFiberCount());
                Assert.assertEquals(1, runtime.getLiveFiberCount());
                Assert.assertEquals(0, runtime.getMountedCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertEquals(0, runtime.getQueuedCount());
                Assert.assertEquals(1, runtime.getRetainedFiberCount());
                Assert.assertEquals(taskCount - 1, runtime.getRetiredFiberCount());
                Assert.assertEquals(taskCount, frameSequence.getReduceFinishedCounter().get());

                dispatcher.close();
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
            } finally {
                while (waitQueue.size() > 0) {
                    waitQueue.fire(1, true);
                    runtime.drain(taskCount);
                }
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testOrderedTaskHoldsCursorWhileParked() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> park(waitQueue),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0, false);
                pubSeq.done(cursor);

                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(0, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(1, runtime.getOutstandingTaskCount());
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                waitQueue.fire(1, false);
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    // An owner that may not publish reduces a task it staged once the task's lane is free and no thread took it: the
    // thread that ended the lane's previous task did not take it, here the owner itself, which stole that task, and no
    // other thread ever will. With two lanes, the owner publishes tasks 0 and 1 and stages tasks 2 and 3, then steals
    // task 0, whose reducer turns publication off.
    @Test
    public void testOwnerReducesStagedTaskItMayNotPublish() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE staged AS (SELECT x FROM long_sequence(6))", sqlExecutionContext);
            final MessageBus messageBus = engine.getMessageBus();
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final AtomicReference<PageFrameSequence<StatefulAtom>> sequence = new AtomicReference<>();
            // Only the owner reduces: there are no workers.
            final IntList reducedFrames = new IntList();
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> {
                        reducedFrames.add(task.getFrameIndex());
                        if (task.getFrameIndex() == 0) {
                            sequence.get().setPublicationRefusedForTesting(true);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            sequence.set(frameSequence);
            frameSequence.setLaneCount(2);
            final AtomicInteger collectedCount = new AtomicInteger();
            messageBus.setPageFrameReduceDispatcher(null);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = compiler.compile("staged", sqlExecutionContext).getRecordCursorFactory()
            ) {
                frameSequence.of(factory, context, null, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                collectWithDeadline(frameSequence, collectedCount);
                Assert.assertEquals(6, collectedCount.get());
                // The owner stole tasks 0 and 1 from the queue and reduced the staged tasks 2 and 3, and then tasks 4 and
                // 5, which it never dispatched, itself.
                Assert.assertEquals("[0,1,2,3,4,5]", reducedFrames.toString());
                Assert.assertEquals(4, frameSequence.getLocalReduceCount());
                frameSequence.await();
            } finally {
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                Misc.free(frameSequence);
            }
        }, configuration, LOG));
    }

    @Test
    public void testOwnerParksWhenFinishedFrameWaitsBehindClaimedFrame() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE claimed_frame AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberWalWaitQueue framesPublished = new FiberWalWaitQueue();
            final FiberWalWaitQueue reducerWaitQueue = new FiberWalWaitQueue();
            final AtomicBoolean hasStoppedOwner = new AtomicBoolean();
            // Stops the owner once it has published its frames and before it steals any, so that a
            // reducer can claim the first one.
            final WorkStealingStrategy stoppingStrategy = new WorkStealingStrategy() {
                @Override
                public WorkStealingStrategy of(AtomicInteger startedCounter) {
                    return this;
                }

                @Override
                public void onBeforeDirectSteal() {
                    if (hasStoppedOwner.compareAndSet(false, true)) {
                        park(framesPublished);
                    }
                }

                @Override
                public boolean shouldSteal(int finishedCount) {
                    return true;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    withWorkStealingStrategy(stoppingStrategy),
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, stealingFrameSequence) -> {
                        // Stands in for a reducer that waits for a CPU grant. The owner just reduces what it steals.
                        if (stealingFrameSequence == null) {
                            park(reducerWaitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final SCSequence collectSubSeq = new SCSequence();
            final AtomicInteger collectedFrames = new AtomicInteger();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            try (RecordCursorFactory factory = select("SELECT * FROM claimed_frame")) {
                frameSequence.of(factory, sqlExecutionContext, collectSubSeq, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                Assert.assertEquals(2, frameSequence.getFrameCount());
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        for (int i = 0; i < 2; i++) {
                            frameSequence.collect(frameSequence.next(), false);
                            collectedFrames.incrementAndGet();
                        }
                        frameSequence.await();
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());

                final int shard = frameSequence.getShard();
                Assert.assertFalse(dispatcher.consumeOrdered(
                        0,
                        engine.getMessageBus().getPageFrameReduceQueue(shard),
                        engine.getMessageBus().getPageFrameReduceSubSeq(shard),
                        null
                ));
                Assert.assertEquals(1, dispatcherRuntime.getParkedFiberCount());

                // The owner finishes the second frame and cannot collect it. If it spun here instead of
                // parking, it would keep the carrier, and a CPU grant, that the first frame may need.
                framesPublished.fire(1, false);
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(0, collectedFrames.get());

                reducerWaitQueue.fire(1, false);
                Assert.assertEquals(1, dispatcherRuntime.drain(1));
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (!ownerTask.isDone() && System.nanoTime() < deadline) {
                    ownerRuntime.drain(1);
                }
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(2, collectedFrames.get());
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());
            } finally {
                framesPublished.fire(1, false);
                reducerWaitQueue.fire(1, false);
                dispatcherRuntime.drain(1);
                ownerRuntime.drain(1);
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(frameSequence);
                engine.getMessageBus().setPageFrameReduceDispatcher(null);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testPlainOwnerReducesLocallyWithoutMountingFiber() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE plain_owner AS (
                        SELECT timestamp_sequence(0, 1_000_000) AS completed
                        FROM long_sequence(1_000)
                    )
                    """);
            drainWalQueue();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final PageFrameReduceDispatcher previousDispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM plain_owner WHERE completed = null",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                TestUtils.assertFactoryInTree(factory, AsyncJitFilteredRecordCursorFactory.class);
                final long mountCount = runtime.getMountCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(mountCount, runtime.getMountCount());
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
            } finally {
                try {
                    close(runtime);
                } finally {
                    engine.getMessageBus().setPageFrameReduceDispatcher(previousDispatcher);
                    Misc.free(dispatcher);
                }
            }
        });
    }

    @Test
    public void testProgressBeforeTimerPreservesCancellation() throws Exception {
        assertProgressBeforeTimer(false, ProgressBeforeTimerScenario.PRIMARY_CANCEL);
        assertProgressBeforeTimer(true, ProgressBeforeTimerScenario.PRIMARY_CANCEL);
        assertProgressBeforeTimer(true, ProgressBeforeTimerScenario.SUPPLEMENTAL_CANCEL);
    }

    @Test
    public void testProgressBeforeTimerPreservesRuntimeQuiesce() throws Exception {
        assertProgressBeforeTimer(false, ProgressBeforeTimerScenario.RUNTIME_QUIESCE);
        assertProgressBeforeTimer(true, ProgressBeforeTimerScenario.RUNTIME_QUIESCE);
    }

    @Test
    public void testProgressBeforeTimerPreservesTimerShutdown() throws Exception {
        assertProgressBeforeTimer(false, ProgressBeforeTimerScenario.TIMER_SHUTDOWN);
        assertProgressBeforeTimer(true, ProgressBeforeTimerScenario.TIMER_SHUTDOWN);
        assertProgressBeforeTimer(false, ProgressBeforeTimerScenario.TIMER_SHUTDOWN_DURING_REGISTRATION);
        assertProgressBeforeTimer(true, ProgressBeforeTimerScenario.TIMER_SHUTDOWN_DURING_REGISTRATION);
    }

    @Test
    public void testPublicationRefusalReasonIsNotAskedTwice() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            x,
                            x::varchar AS k,
                            timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts)
                    """);
            drainWalQueue();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

            final FiberRuntime ownerRuntime = new RecordingFiberDispatchController().createRuntime(1);
            final FiberRuntime reduceRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    reduceRuntime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                assertPublicationRefusalSurvivesPolicyChange(
                        ownerRuntime,
                        reduceRuntime,
                        "SELECT * FROM tab WHERE x > 0",
                        AsyncFilteredRecordCursorFactory.class
                );
                assertPublicationRefusalSurvivesPolicyChange(
                        ownerRuntime,
                        reduceRuntime,
                        "SELECT k, count() FROM tab GROUP BY k",
                        AsyncGroupByRecordCursorFactory.class
                );
            } finally {
                close(ownerRuntime);
                close(reduceRuntime);
                Misc.free(dispatcher);
                engine.getMessageBus().setPageFrameReduceDispatcher(null);
            }
        });
    }

    @Test
    public void testQuiesceDoesNotWaitForActivePublication() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final Thread quiesceThread = new Thread(() -> {
                try {
                    runtime.beginQuiesce();
                } catch (Throwable th) {
                    failure.set(th);
                }
            });
            boolean isPublicationHeld = false;
            try {
                Assert.assertTrue(dispatcher.tryAcquirePublication());
                isPublicationHeld = true;
                quiesceThread.start();
                quiesceThread.join(1_000);
                final boolean hasReturnedBeforeRelease = !quiesceThread.isAlive();
                dispatcher.releasePublication();
                isPublicationHeld = false;
                quiesceThread.join(5_000);

                Assert.assertTrue("beginQuiesce() waited for publication release", hasReturnedBeforeRelease);
                Assert.assertFalse("beginQuiesce() did not return", quiesceThread.isAlive());
                Assert.assertNull(failure.get());
                Assert.assertFalse(dispatcher.tryAcquirePublication());
                Assert.assertEquals(PageFrameReduceDispatcher.PUBLICATION_CLOSED, dispatcher.acquirePublication());
            } finally {
                if (isPublicationHeld) {
                    dispatcher.releasePublication();
                }
                if (quiesceThread.isAlive()) {
                    quiesceThread.join(5_000);
                }
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testQuiesceDrainsPublishedTasksWithoutRunningReducers() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameSequence<StatefulAtom> orderedFrameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> Assert.fail("ordered reducer must not run during shutdown drain"),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final UnorderedPageFrameSequence<StatefulAtom> unorderedFrameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> Assert.fail("unordered reducer must not run during shutdown drain"),
                    1
            );
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);

                final int shard = 0;
                final long orderedCursor = engine.getMessageBus().getPageFrameReducePubSeq(shard).next();
                Assert.assertTrue(orderedCursor > -1);
                engine.getMessageBus()
                        .getPageFrameReduceQueue(shard)
                        .get(orderedCursor)
                        .of(orderedFrameSequence, 0, false);
                engine.getMessageBus().getPageFrameReducePubSeq(shard).done(orderedCursor);

                final long unorderedCursor = engine.getMessageBus().getUnorderedPageFrameReducePubSeq().next();
                Assert.assertTrue(unorderedCursor > -1);
                engine.getMessageBus()
                        .getUnorderedPageFrameReduceQueue()
                        .get(unorderedCursor)
                        .of(unorderedFrameSequence, 0);
                engine.getMessageBus().getUnorderedPageFrameReducePubSeq().done(unorderedCursor);

                runtime.beginQuiesce();

                Assert.assertFalse(dispatcher.tryAcquirePublication());
                Assert.assertFalse(orderedFrameSequence.isActive());
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_CANCELLED,
                        orderedFrameSequence.getCancelReason()
                );
                Assert.assertEquals(1, orderedFrameSequence.getReduceFinishedCounter().get());
                Assert.assertFalse(unorderedFrameSequence.isActive());
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_CANCELLED,
                        unorderedFrameSequence.getCancelReason()
                );
                Assert.assertEquals(-1, unorderedFrameSequence.getDoneLatch().getCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(orderedFrameSequence);
                Misc.free(unorderedFrameSequence);
            }
        });
    }

    @Test
    public void testQuiesceDuringContinuationDispatchAheadDoesNotCancel() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            x,
                            x::varchar AS k,
                            timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts)
                    """);
            execute("CREATE TABLE d AS (SELECT x k, x * 2 w FROM long_sequence(500))");
            drainWalQueue();
            // Ten frames of 200 probe rows, first task capped at 50 rows so row 51 continues frame 0.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 4);
            sqlExecutionContext.changePageFrameSizes(200, 200);
            sqlExecutionContext.setParallelHashJoinEnabled(true);
            AsyncHashJoinRecordCursorFactory.setFirstTaskRowsForTesting(50);

            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final PageFrameReduceDispatcher previousDispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                final int shardCount = engine.getMessageBus().getPageFrameReduceShardCount();
                // 1) Direct completion-tracked PageFrameSequence: public dispatchAhead() during quiesce
                // publishes nothing and does NOT cancel; the next() call then cancels.
                final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                        engine,
                        configuration,
                        engine.getMessageBus(),
                        new StatefulAtom() {
                        },
                        (_, _, task, _, _) -> {
                            task.populateFrameMemory();
                            task.setFilteredRowCount(task.getFrameRowCount());
                        },
                        () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                        1,
                        PageFrameReduceTask.TYPE_HASH_JOIN,
                        true
                );
                try (RecordCursorFactory tableFactory = select("tab")) {
                    sequence.of(tableFactory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                    long heldCursor = -1;
                    try {
                        sequence.prepareForDispatch();
                        heldCursor = sequence.next(1, false);
                        Assert.assertEquals(0, heldCursor);
                        Assert.assertEquals(1, sequence.getDispatchedFrameCount());

                        runtime.beginQuiesce();
                        final LongList pubCursors = new LongList(shardCount);
                        for (int shard = 0; shard < shardCount; shard++) {
                            pubCursors.add(engine.getMessageBus().getPageFrameReducePubSeq(shard).current());
                        }
                        sequence.dispatchAhead(4);
                        Assert.assertTrue("public dispatchAhead must not cancel on quiesce", sequence.isActive());
                        Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                        for (int shard = 0; shard < shardCount; shard++) {
                            Assert.assertEquals(
                                    pubCursors.getQuick(shard),
                                    engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                            );
                        }
                        sequence.collect(heldCursor, false);
                        heldCursor = -1;
                        try {
                            sequence.next(4, false);
                            Assert.fail("next() must cancel on quiesce");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                        }
                        Assert.assertFalse(sequence.isActive());
                        for (int shard = 0; shard < shardCount; shard++) {
                            Assert.assertEquals(
                                    pubCursors.getQuick(shard),
                                    engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                            );
                        }
                    } finally {
                        if (heldCursor > -1) {
                            sequence.collect(heldCursor, true);
                        }
                        sequence.await();
                        sequence.reset();
                    }
                } finally {
                    Misc.free(sequence);
                }

                // 2) End-to-end AsyncHashJoin continuation during quiesce: continueFrame() calls
                // public dispatchAhead(getWindow()), publishes nothing, does not cancel, and finishes
                // reading all 200 rows of frame 0 before frame 1's next() cancels.
                final FiberRuntime joinRuntime = new FiberRuntime(1);
                final PageFrameReduceDispatcher joinDispatcher = new PageFrameReduceDispatcher(
                        engine,
                        engine.getMessageBus(),
                        joinRuntime
                );
                try {
                    engine.getMessageBus().setPageFrameReduceDispatcher(null);
                    engine.getMessageBus().setPageFrameReduceDispatcher(joinDispatcher);
                    try (RecordCursorFactory factory = select("SELECT tab.x, d.w FROM tab LEFT JOIN d ON tab.x = d.k AND d.w > tab.x")) {
                        final AsyncHashJoinRecordCursorFactory join = findHashJoin(factory);
                        Assert.assertNotNull(join);
                        final LongList publicationCursors = new LongList(shardCount);
                        int rows = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            // Read the first 50 rows (the capped first task of frame 0).
                            for (int i = 0; i < 50; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                rows++;
                            }
                            Assert.assertEquals(1, join.getDispatchedFrameCount());
                            joinRuntime.beginQuiesce();
                            for (int shard = 0; shard < shardCount; shard++) {
                                publicationCursors.add(engine.getMessageBus().getPageFrameReducePubSeq(shard).current());
                            }
                            // Row 51 triggers continueFrame() -> dispatchAhead(getWindow()), which
                            // must not cancel, so rows 51..200 of frame 0 all read cleanly.
                            for (int i = 50; i < 200; i++) {
                                Assert.assertTrue("expected row " + (i + 1) + " from frame 0 continuation", cursor.hasNext());
                                rows++;
                            }
                            Assert.assertTrue(join.isExecutionActive());
                            Assert.assertEquals(1, join.getDispatchedFrameCount());
                            for (int shard = 0; shard < shardCount; shard++) {
                                Assert.assertEquals(
                                        publicationCursors.getQuick(shard),
                                        engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                                );
                            }
                            // Fetching frame 1 calls next(), which cancels on quiesce.
                            try {
                                cursor.hasNext();
                                Assert.fail("next() for frame 1 must cancel on quiesce");
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                            }
                            Assert.assertEquals(200, rows);
                            for (int shard = 0; shard < shardCount; shard++) {
                                Assert.assertEquals(
                                        publicationCursors.getQuick(shard),
                                        engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                                );
                            }
                        }
                        Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                } finally {
                    close(joinRuntime);
                    Misc.free(joinDispatcher);
                }
            } finally {
                engine.getMessageBus().setPageFrameReduceDispatcher(previousDispatcher);
                AsyncHashJoinRecordCursorFactory.setFirstTaskRowsForTesting(AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testQuiesceFastPathSkipsPublicationWhenAllDispatchedOrWindowFull() throws Exception {
        // Under a quiescing dispatcher on a non-fiber owner with laneCount == 0, completion-tracked
        // next() must skip tryAcquirePublication() and avoid cancelling when either:
        // (a) the sequence already dispatched every task (dispatchStartTaskIndex >= taskCount), or
        // (b) the dispatch window is full (dispatchStartTaskIndex - collectedTaskCount >= limit).
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab2 AS (
                        SELECT x, timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts)
                    """);
            execute("""
                    CREATE TABLE tab10 AS (
                        SELECT x, timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts)
                    """);
            drainWalQueue();
            sqlExecutionContext.changePageFrameSizes(200, 200);
            final PageFrameReduceDispatcher previousDispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
            try {
                for (boolean isAllDispatched : new boolean[]{true, false}) {
                    final String tableName = isAllDispatched ? "tab2" : "tab10";
                    final int expectedTaskCount = isAllDispatched ? 2 : 10;
                    final int postQuiesceLimit = isAllDispatched ? 2 : 1;
                    final FiberRuntime runtime = new FiberRuntime(1);
                    final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                            engine,
                            engine.getMessageBus(),
                            runtime
                    );
                    final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (_, _, task, _, _) -> {
                                task.populateFrameMemory();
                                task.setFilteredRowCount(task.getFrameRowCount());
                            },
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                            1,
                            PageFrameReduceTask.TYPE_HASH_JOIN,
                            true
                    );
                    try (RecordCursorFactory tableFactory = select(tableName)) {
                        engine.getMessageBus().setPageFrameReduceDispatcher(null);
                        engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                        sequence.of(tableFactory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                        long heldCursor = -1;
                        try {
                            sequence.prepareForDispatch();
                            Assert.assertEquals(expectedTaskCount, sequence.getTaskCount());
                            // Dispatch frames 0 and 1, reduce frame 0 via owner steal, then reduce frame 1 via dispatcher.
                            heldCursor = sequence.next(2, false);
                            Assert.assertEquals(0, heldCursor);
                            Assert.assertEquals(2, sequence.getDispatchedFrameCount());

                            final int shard = sequence.getShard();
                            final long deadline = System.nanoTime() + 5_000_000_000L;
                            while (sequence.getReduceFinishedCounter().get() < 2) {
                                Assert.assertTrue("frame 1 was not reduced", System.nanoTime() < deadline);
                                dispatcher.consumeOrdered(
                                        -1,
                                        engine.getMessageBus().getPageFrameReduceQueue(shard),
                                        engine.getMessageBus().getPageFrameReduceSubSeq(shard),
                                        null
                                );
                                runtime.drain(8);
                                Os.pause();
                            }

                            sequence.collect(heldCursor, false);
                            heldCursor = -1;

                            runtime.beginQuiesce();
                            final long pubBefore = engine.getMessageBus().getPageFrameReducePubSeq(shard).current();

                            // The dispatcher already reduced frame 1; the fast-path skips tryAcquirePublication() without cancelling.
                            heldCursor = sequence.next(postQuiesceLimit, false);
                            Assert.assertEquals(1, heldCursor);
                            Assert.assertTrue(sequence.isActive());
                            Assert.assertEquals(1, sequence.getTask(heldCursor).getFrameIndex());
                            Assert.assertEquals(200, sequence.getTask(heldCursor).getFrameRowCount());
                            Assert.assertEquals(pubBefore, engine.getMessageBus().getPageFrameReducePubSeq(shard).current());

                            sequence.collect(heldCursor, false);
                            heldCursor = -1;

                            if (!isAllDispatched) {
                                // Frame 2 still needs dispatch: next() calls tryAcquirePublication() and cancels on quiesce.
                                try {
                                    sequence.next(postQuiesceLimit, false);
                                    Assert.fail("next() for frame 2 must cancel on quiesce");
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                                    Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                                }
                                Assert.assertFalse(sequence.isActive());
                            }
                            Assert.assertEquals(0, sequence.getLocalReduceCount());
                            Assert.assertEquals(pubBefore, engine.getMessageBus().getPageFrameReducePubSeq(shard).current());
                        } finally {
                            if (heldCursor > -1) {
                                sequence.collect(heldCursor, true);
                            }
                            sequence.await();
                            sequence.reset();
                        }
                    } finally {
                        Misc.free(sequence);
                        close(runtime);
                        Misc.free(dispatcher);
                    }
                }
            } finally {
                engine.getMessageBus().setPageFrameReduceDispatcher(null);
                engine.getMessageBus().setPageFrameReduceDispatcher(previousDispatcher);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testQuiesceMidReadStopsDispatchAhead() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            x,
                            x::varchar AS k,
                            timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts)
                    """);
            execute("CREATE TABLE d AS (SELECT x k, x * 2 w FROM long_sequence(500))");
            drainWalQueue();
            // Ten frames of a hundred probe rows, each of which yields one row, with a window of two.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 2);
            sqlExecutionContext.changePageFrameSizes(100, 100);
            sqlExecutionContext.setParallelHashJoinEnabled(true);

            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                try (RecordCursorFactory factory = select("SELECT tab.x, d.w FROM tab LEFT JOIN d ON tab.x = d.k AND d.w > tab.x")) {
                    final AsyncHashJoinRecordCursorFactory join = findHashJoin(factory);
                    Assert.assertNotNull(join);
                    final int shardCount = engine.getMessageBus().getPageFrameReduceShardCount();
                    final LongList publicationCursors = new LongList(shardCount);
                    int rows = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // The test thread owns the query, outside the dispatcher's runtime: the first row
                        // publishes the first window, frames 0 and 1.
                        Assert.assertTrue(cursor.hasNext());
                        rows++;
                        Assert.assertEquals(2, join.getDispatchedFrameCount());
                        // The dispatcher's fibers join frame 1, so that the consumer finds it ready.
                        final long deadline = System.nanoTime() + 5_000_000_000L;
                        while (join.getReducedFrameCount() < join.getDispatchedFrameCount()) {
                            Assert.assertTrue("frame 1 was not joined", System.nanoTime() < deadline);
                            for (int shard = 0; shard < shardCount; shard++) {
                                dispatcher.consumeOrdered(
                                        -1,
                                        engine.getMessageBus().getPageFrameReduceQueue(shard),
                                        engine.getMessageBus().getPageFrameReduceSubSeq(shard),
                                        null
                                );
                            }
                            runtime.drain(8);
                            Os.pause();
                        }
                        runtime.beginQuiesce();
                        for (int shard = 0; shard < shardCount; shard++) {
                            publicationCursors.add(engine.getMessageBus().getPageFrameReducePubSeq(shard).current());
                        }
                        // The consumer finishes frame 0 (100 rows), then calls next() to fetch
                        // frame 1: completion-tracked nextReduced() attempts to publish frame 2
                        // ahead and cancels immediately upon quiesce, with 0 publications after
                        // beginQuiesce().
                        try {
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.fail("a query over a quiescing dispatcher must cancel");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                        }
                        Assert.assertEquals(100, rows);
                        for (int shard = 0; shard < shardCount; shard++) {
                            Assert.assertEquals(
                                    publicationCursors.getQuick(shard),
                                    engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                            );
                        }
                    }
                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testQuiescePreservesSuccessfulOrderedSequence() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> Assert.fail("ordered reducer must not run during shutdown drain"),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                Assert.assertFalse(frameSequence.isActive());

                final int shard = 0;
                final MCSequence subSeq = engine.getMessageBus().getPageFrameReduceSubSeq(shard);
                final long cursor = engine.getMessageBus().getPageFrameReducePubSeq(shard).next();
                Assert.assertTrue(cursor > -1);
                engine.getMessageBus()
                        .getPageFrameReduceQueue(shard)
                        .get(cursor)
                        .of(frameSequence, 0, false);
                engine.getMessageBus().getPageFrameReducePubSeq(shard).done(cursor);

                runtime.beginQuiesce();

                Assert.assertTrue(dispatcher.isQuiesced());
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, frameSequence.getCancelReason());
                Assert.assertEquals(1, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(cursor, subSeq.current());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testQuiescePreservesSuccessfulUnorderedSequence() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> Assert.fail("unordered reducer must not run during shutdown drain"),
                    1
            );
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                Assert.assertFalse(frameSequence.isActive());

                final RingQueue<UnorderedPageFrameReduceTask> queue = engine.getMessageBus()
                        .getUnorderedPageFrameReduceQueue();
                final MCSequence subSeq = engine.getMessageBus().getUnorderedPageFrameReduceSubSeq();
                final long cursor = engine.getMessageBus().getUnorderedPageFrameReducePubSeq().next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0);
                engine.getMessageBus().getUnorderedPageFrameReducePubSeq().done(cursor);

                runtime.beginQuiesce();

                Assert.assertTrue(dispatcher.isQuiesced());
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, frameSequence.getCancelReason());
                Assert.assertEquals(-1, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(cursor, subSeq.current());
                Assert.assertNull(queue.get(cursor).getFrameSequence());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testQuiesceWakesProgressWaiterHoldingPublication() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger waitReason = new AtomicInteger(FiberWaitCoordinator.REASON_NONE);
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertTrue(dispatcher.tryAcquirePublication());
                    try {
                        final long observedProgress = dispatcher.getProgressVersion();
                        while (true) {
                            final int reason = dispatcher.awaitProgress(observedProgress, null);
                            if (reason != FiberWaitCoordinator.REASON_TIMER) {
                                waitReason.set(reason);
                                return true;
                            }
                        }
                    } finally {
                        dispatcher.releasePublication();
                    }
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertFalse(ownerTask.isDone());

                dispatcherRuntime.beginQuiesce();
                Assert.assertFalse(dispatcher.isQuiesced());
                Assert.assertEquals(1, ownerRuntime.drain(1));
                dispatcherRuntime.drain(1);

                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(FiberWaitCoordinator.REASON_PROGRESS, waitReason.get());
                Assert.assertTrue(dispatcher.isQuiesced());
            } finally {
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testQuiescedDispatcherCancelsQueriesInsteadOfLocalReduce() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            x,
                            x::varchar AS k,
                            timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts)
                    """);
            drainWalQueue();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                runtime.beginQuiesce();
                assertQueryCancelledByQuiesce("SELECT * FROM tab WHERE x > 0");
                assertQueryCancelledByQuiesce("SELECT count() FROM tab WHERE x > 0");
                assertQueryCancelledByQuiesce("SELECT k, count() FROM tab GROUP BY k");
                assertQueryCancelledByQuiesce("SELECT ts, count() FROM tab SAMPLE BY 1m");
            } finally {
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    // The reduce scope hands the query circuit breaker, as its cancellation source, to the query owner alone, so that
    // a wait on the owner's fiber may check it. A reduce fiber, an owner that steals another query's task and the owner
    // of an uninterruptible query get none, and the owner's own source comes back once the reduce ends.
    @Test
    public void testReduceScopeHandsCircuitBreakerOnlyToOwner() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final AtomicBooleanCircuitBreaker ownerCircuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            final AtomicBooleanCircuitBreaker foreignCircuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            final CancellationBinding.Source connectionSource = newConnectionSource();
            final ObjList<CancellationBinding.Source> reducerSources = new ObjList<>();
            final ObjList<CancellationBinding.Source> ownerSources = new ObjList<>();
            final PageFrameReducer reducer =
                    (_, _, _, _, _) -> reducerSources.add(SuspensionScope.getCancellationSource());
            final UnorderedPageFrameReducer unorderedReducer =
                    (_, _, _, _, _, _) -> reducerSources.add(SuspensionScope.getCancellationSource());
            final PageFrameSequence<StatefulAtom> ownerSequence =
                    newScopeProbeSequence(reducer, ownerCircuitBreaker, false);
            final PageFrameSequence<StatefulAtom> foreignSequence =
                    newScopeProbeSequence(reducer, foreignCircuitBreaker, false);
            final PageFrameSequence<StatefulAtom> uninterruptibleSequence =
                    newScopeProbeSequence(reducer, ownerCircuitBreaker, true);
            final UnorderedPageFrameSequence<StatefulAtom> unorderedOwnerSequence =
                    newUnorderedScopeProbeSequence(unorderedReducer, ownerCircuitBreaker);
            final UnorderedPageFrameSequence<StatefulAtom> unorderedForeignSequence =
                    newUnorderedScopeProbeSequence(unorderedReducer, foreignCircuitBreaker);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    4
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final RingQueue<UnorderedPageFrameReduceTask> unorderedQueue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    4
            );
            final MPSequence unorderedPubSeq = new MPSequence(unorderedQueue.getCycle());
            final MCSequence unorderedSubSeq = new MCSequence(unorderedQueue.getCycle());
            unorderedPubSeq.then(unorderedSubSeq).then(unorderedPubSeq);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    SuspensionScope.enterCancellationSource(connectionSource);
                    // Its own task, then another query's.
                    for (int i = 0; i < 2; i++) {
                        Assert.assertFalse(PageFrameReduceJob.consumeQueue(
                                queue,
                                subSeq,
                                record,
                                circuitBreaker,
                                ownerSequence
                        ));
                        ownerSources.add(SuspensionScope.getCancellationSource());
                    }
                    Assert.assertFalse(PageFrameReduceJob.consumeQueue(
                            queue,
                            subSeq,
                            record,
                            circuitBreaker,
                            uninterruptibleSequence
                    ));
                    ownerSources.add(SuspensionScope.getCancellationSource());
                    for (int i = 0; i < 2; i++) {
                        Assert.assertFalse(UnorderedPageFrameReduceJob.consumeQueue(
                                unorderedQueue,
                                unorderedSubSeq,
                                record,
                                circuitBreaker,
                                unorderedOwnerSequence
                        ));
                        ownerSources.add(SuspensionScope.getCancellationSource());
                    }
                    return true;
                }
            };
            try {
                // A reduce fiber takes two tasks in one batch, from each queue.
                publish(pubSeq, queue, ownerSequence, 0);
                publish(pubSeq, queue, ownerSequence, 1);
                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(2, ownerSequence.getReduceFinishedCounter().get());
                publishUnordered(unorderedPubSeq, unorderedQueue, unorderedOwnerSequence, 0);
                publishUnordered(unorderedPubSeq, unorderedQueue, unorderedOwnerSequence, 1);
                Assert.assertFalse(dispatcher.consumeUnordered(0, unorderedQueue, unorderedSubSeq, null));
                Assert.assertEquals(-2, unorderedOwnerSequence.getDoneLatch().getCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(4, reducerSources.size());
                for (int i = 0; i < 4; i++) {
                    Assert.assertNull(reducerSources.getQuick(i));
                }

                reducerSources.clear();
                publish(pubSeq, queue, ownerSequence, 2);
                publish(pubSeq, queue, foreignSequence, 0);
                publish(pubSeq, queue, uninterruptibleSequence, 0);
                publishUnordered(unorderedPubSeq, unorderedQueue, unorderedOwnerSequence, 2);
                publishUnordered(unorderedPubSeq, unorderedQueue, unorderedForeignSequence, 0);
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(5, reducerSources.size());
                Assert.assertSame(ownerCircuitBreaker, reducerSources.getQuick(0));
                Assert.assertNull(reducerSources.getQuick(1));
                Assert.assertNull(reducerSources.getQuick(2));
                Assert.assertSame(ownerCircuitBreaker, reducerSources.getQuick(3));
                Assert.assertNull(reducerSources.getQuick(4));
                Assert.assertEquals(5, ownerSources.size());
                for (int i = 0; i < 5; i++) {
                    Assert.assertSame(connectionSource, ownerSources.getQuick(i));
                }
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(circuitBreaker);
                Misc.free(record);
                Misc.free(ownerSequence);
                Misc.free(foreignSequence);
                Misc.free(uninterruptibleSequence);
                Misc.free(unorderedOwnerSequence);
                Misc.free(unorderedForeignSequence);
                Misc.free(queue);
                Misc.free(unorderedQueue);
            }
        });
    }

    @Test
    public void testReduceScopeHandsCircuitBreakerToOwnerReducingLocally() throws Exception {
        assertOwnerReducesLocally(true);
    }

    @Test
    public void testReduceScopeHandsCircuitBreakerToUnorderedOwnerReducingLocally() throws Exception {
        assertUnorderedOwnerReducesLocally(true);
    }

    @Test
    public void testReduceScopeLeavesPlainOwnerSourceAlone() throws Exception {
        assertOwnerReducesLocally(false);
    }

    @Test
    public void testReduceScopeLeavesPlainUnorderedOwnerSourceAlone() throws Exception {
        assertUnorderedOwnerReducesLocally(false);
    }

    @Test
    public void testSameRuntimeOwnerFallsBackToLocalReduce() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger publicationCount = new AtomicInteger();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    if (dispatcher.tryAcquirePublication()) {
                        publicationCount.incrementAndGet();
                        dispatcher.releasePublication();
                    }
                    return true;
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(0, publicationCount.get());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertEquals(0, runtime.getParkedFiberCount());
                Assert.assertTrue(dispatcher.tryAcquirePublication());
                dispatcher.releasePublication();
            } finally {
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testSameRuntimeProductionPublishersReduceLocally() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT
                            x,
                            x::varchar AS k,
                            timestamp_sequence(0, 1_000_000) AS ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts)
                    """);
            drainWalQueue();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            // A walking hash join, whose probe rows each yield one row, and its rows on the ordinary
            // plan, read before the dispatcher takes the reduce queues.
            execute("CREATE TABLE d AS (SELECT x k, x * 2 w FROM long_sequence(500))");
            final String joinSql = "SELECT tab.x, d.w FROM tab LEFT JOIN d ON tab.x = d.k AND d.w > tab.x";
            final String expectedJoinRows;
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            try (
                    RecordCursorFactory factory = select(joinSql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertNull(findHashJoin(factory));
                final StringSink sink = new StringSink();
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                }
                expectedJoinRows = sink.toString();
            }

            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                final int shardCount = engine.getMessageBus().getPageFrameReduceShardCount();
                final LongList orderedPublicationCursors = new LongList(shardCount);
                for (int shard = 0; shard < shardCount; shard++) {
                    orderedPublicationCursors.add(
                            engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                    );
                }
                final long unorderedPublicationCursor = engine.getMessageBus()
                        .getUnorderedPageFrameReducePubSeq()
                        .current();

                assertSameRuntimeQueryReducesLocally(
                        runtime,
                        dispatcher,
                        "SELECT * FROM tab WHERE x > 0",
                        AsyncFilteredRecordCursorFactory.class
                );
                assertSameRuntimeQueryReducesLocally(
                        runtime,
                        dispatcher,
                        "SELECT k, count() FROM tab GROUP BY k",
                        AsyncGroupByRecordCursorFactory.class
                );
                // The hash join over ten frames: each frame that the owner reduced locally would have
                // the frames after it go out ahead of the consumer, which the dispatcher refuses too.
                sqlExecutionContext.changePageFrameSizes(100, 100);
                sqlExecutionContext.setParallelHashJoinEnabled(true);
                try {
                    TestUtils.assertEquals(
                            expectedJoinRows,
                            assertSameRuntimeQueryReducesLocally(runtime, dispatcher, joinSql, AsyncHashJoinRecordCursorFactory.class)
                    );
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                }
                for (int shard = 0; shard < shardCount; shard++) {
                    Assert.assertEquals(
                            orderedPublicationCursors.getQuick(shard),
                            engine.getMessageBus().getPageFrameReducePubSeq(shard).current()
                    );
                }
                Assert.assertEquals(
                        unorderedPublicationCursor,
                        engine.getMessageBus().getUnorderedPageFrameReducePubSeq().current()
                );
            } finally {
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testSaturatedOwnerFiberWaitsWithoutClaimingCursor() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicReference<PageFrameSequence<?>> observedStealingSequence = new AtomicReference<>();
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, task, _, stealingFrameSequence) -> {
                        observedStealingSequence.set(stealingFrameSequence);
                        if (task.getFrameIndex() == 0) {
                            park(waitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    ownerFailure.compareAndSet(null, th);
                }

                @Override
                protected boolean runStep() {
                    // the resumed dispatcher fiber drains the whole queue in one batch
                    Assert.assertTrue(dispatcher.consumeOrdered(-1, queue, subSeq, frameSequence));
                    return true;
                }
            };
            try {
                for (int i = 0; i < 2; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(frameSequence, i, false);
                    pubSeq.done(cursor);
                }

                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(0, subSeq.current());
                Assert.assertEquals(1, dispatcherRuntime.getParkedFiberCount());

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());
                Assert.assertEquals(0, subSeq.current());

                waitQueue.fire(1, false);
                Assert.assertEquals(1, dispatcherRuntime.drain(1));
                Assert.assertEquals(1, subSeq.current());
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(ownerFailure.get());
                // both frames completed inside the batch: no second mount
                Assert.assertEquals(0, dispatcherRuntime.drain(1));
                Assert.assertNull(observedStealingSequence.get());
                Assert.assertEquals(2, frameSequence.getReduceFinishedCounter().get());
            } finally {
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testSteadyStateOrderedDispatchAllocatesNoJavaHeap() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final com.sun.management.ThreadMXBean threadMXBean = scope.getBean();
                for (int i = 0; i < 10_000; i++) {
                    runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                }

                long minAllocatedBytes = Long.MAX_VALUE;
                for (int round = 0; round < 5; round++) {
                    final long allocatedBefore = threadMXBean.getCurrentThreadAllocatedBytes();
                    for (int i = 0; i < 100_000; i++) {
                        runOrdered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                    }
                    minAllocatedBytes = Math.min(
                            minAllocatedBytes,
                            threadMXBean.getCurrentThreadAllocatedBytes() - allocatedBefore
                    );
                }
                Assert.assertEquals(0, minAllocatedBytes);
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testSupplementalCancellationWakesProgressWaiter() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberCancellationSignal cancellationSignal = new FiberCancellationSignal();
            final FiberCancellationSignal supplementalCancellationSignal = new FiberCancellationSignal();
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger waitReason = new AtomicInteger(FiberWaitCoordinator.REASON_NONE);
            final FiberTask task = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    waitReason.set(dispatcher.awaitProgress(
                            frameSequence,
                            frameSequence.getProgressVersion(),
                            dispatcher.getProgressVersion(),
                            cancellationSignal,
                            supplementalCancellationSignal
                    ));
                    return true;
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertFalse(task.isDone());
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                supplementalCancellationSignal.cancel();
                Assert.assertEquals(1, runtime.drain(1));

                Assert.assertTrue(task.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(FiberWaitCoordinator.REASON_CANCEL, waitReason.get());
                Assert.assertFalse(cancellationSignal.isCancelled(cancellationSignal.getGeneration()));
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testTaskPoolAcquisitionFailureAndDoubleRelease() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final RuntimeException injected = new RuntimeException("injected page-frame task creation failure");
            try {
                circuitBreakerConfiguration = failingCircuitBreakerConfiguration(injected);
                try {
                    dispatcher.acquireTaskLeaseForTesting();
                    Assert.fail("expected injected task creation failure");
                } catch (RuntimeException th) {
                    Assert.assertSame(injected, th);
                } finally {
                    circuitBreakerConfiguration = null;
                }

                final boolean isRawLeaseGranted = dispatcher.tryLeaseTaskForTesting();
                try {
                    Assert.assertTrue(isRawLeaseGranted);
                } finally {
                    dispatcher.releaseTaskLeaseForTesting();
                }

                final PageFrameReduceDispatcher.TaskLeaseForTesting taskLease =
                        dispatcher.acquireTaskLeaseForTesting();
                taskLease.release();
                try {
                    taskLease.release();
                    Assert.fail("expected repeated task lease release to fail");
                } catch (IllegalStateException e) {
                    TestUtils.assertContains(e.getMessage(), "already released");
                }
            } finally {
                circuitBreakerConfiguration = null;
                close(runtime);
                Misc.free(dispatcher);
            }
        });
    }

    @Test
    public void testTaskPoolReleaseRacingCloseDoesNotRetainTask() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 128; i++) {
                final FiberRuntime runtime = new FiberRuntime(1);
                final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                        engine,
                        engine.getMessageBus(),
                        runtime
                );
                try {
                    final PageFrameReduceDispatcher.TaskLeaseForTesting taskLease =
                            dispatcher.acquireTaskLeaseForTesting();

                    final CountDownLatch start = new CountDownLatch(1);
                    final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
                    final AtomicReference<Throwable> releaseFailure = new AtomicReference<>();
                    final Thread closeThread = new Thread(() -> {
                        try {
                            start.await();
                            dispatcher.closeTaskPoolForTesting();
                        } catch (Throwable th) {
                            closeFailure.set(th);
                        }
                    });
                    final Thread releaseThread = new Thread(() -> {
                        try {
                            start.await();
                            taskLease.release();
                        } catch (Throwable th) {
                            releaseFailure.set(th);
                        }
                    });
                    closeThread.start();
                    releaseThread.start();
                    start.countDown();
                    closeThread.join(5_000);
                    releaseThread.join(5_000);

                    Assert.assertFalse("task-pool close did not return", closeThread.isAlive());
                    Assert.assertFalse("task release did not return", releaseThread.isAlive());
                    Assert.assertNull(releaseFailure.get());
                    if (closeFailure.get() != null) {
                        Assert.assertTrue(closeFailure.get() instanceof IllegalStateException);
                        TestUtils.assertContains(closeFailure.get().getMessage(), "closed with leased tasks");
                    }
                    Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                    Assert.assertFalse(dispatcher.tryLeaseTaskForTesting());
                } finally {
                    close(runtime);
                    Misc.free(dispatcher);
                }
            }
        });
    }

    @Test
    public void testTimerWakeChecksCircuitBreakerWithoutReturningToCaller() throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, 10);
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final AtomicBooleanCircuitBreaker circuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            class WaitingSequence extends PageFrameSequence<StatefulAtom> {
                WaitingSequence() {
                    super(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (_, _, _, _, _) -> {
                            },
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                            1,
                            PageFrameReduceTask.TYPE_FILTER
                    );
                }

                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return circuitBreaker;
                }

                void awaitOwnProgress() {
                    awaitProgress(dispatcher, getProgressVersion(), false);
                }
            }
            final WaitingSequence frameSequence = new WaitingSequence();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger returnCount = new AtomicInteger();
            final FiberTask task = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    frameSequence.awaitOwnProgress();
                    returnCount.incrementAndGet();
                    return true;
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                final long timerPeriodsDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
                while (System.nanoTime() < timerPeriodsDeadline) {
                    runtime.drain(8);
                }
                Assert.assertFalse("a timer wake returned to the caller", task.isDone());
                Assert.assertEquals(0, returnCount.get());

                circuitBreaker.cancel();
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (!task.isDone() && System.nanoTime() < deadline) {
                    runtime.drain(8);
                }
                Assert.assertTrue("a timer wake did not check the circuit breaker", task.isDone());
                Assert.assertEquals(0, returnCount.get());
                Assert.assertTrue(failure.get() instanceof CairoException e && e.isInterruption());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    // Work without a limit hands its tasks to helpers without a permit, whatever the context would grant.
    @Test
    public void testUnlimitedWorkTakesNoHelperPermits() throws Exception {
        assertHelperPermitsOnEachPath(permitLimit -> new HelperPermitContext(permitLimit, false));
    }

    @Test
    public void testUnorderedDirectStealRebindsWorkStealBreakerToOwnQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE unordered_steal_rebind AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final FiberRuntime runtime = new FiberRuntime(1);
            final AtomicBooleanCircuitBreaker foreignBreaker = new AtomicBooleanCircuitBreaker(engine);
            foreignBreaker.cancel();
            final UnorderedPageFrameSequence<StatefulAtom> foreignSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return foreignBreaker;
                }
            };
            final AtomicInteger localReduceCount = new AtomicInteger();
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> localReduceCount.incrementAndGet(),
                    1
            );
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final RingQueue<UnorderedPageFrameReduceTask> queue = engine.getMessageBus().getUnorderedPageFrameReduceQueue();
            final MPSequence pubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
            final MCSequence subSeq = engine.getMessageBus().getUnorderedPageFrameReduceSubSeq();
            final LongList claimedCursors = new LongList();
            try (RecordCursorFactory factory = select("SELECT * FROM unordered_steal_rebind")) {
                // Saturate the global queue with foreign tasks so the owner's publish attempt
                // fails, then leave exactly one task available: the owner's first direct steal
                // succeeds (rebinding the work-steal breaker), the second finds nothing and
                // consults the breaker before falling back to a local reduce.
                final int capacity = queue.getCycle();
                for (int i = 0; i < capacity; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(foreignSequence, 0);
                    pubSeq.done(cursor);
                }
                for (int i = 0; i < capacity - 1; i++) {
                    final long cursor = subSeq.next();
                    Assert.assertTrue(cursor > -1);
                    claimedCursors.add(cursor);
                }

                frameSequence.of(factory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                Assert.assertEquals(2, frameSequence.getFrameCount());
                frameSequence.dispatchAndAwait();

                Assert.assertTrue(frameSequence.isActive());
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_OK, frameSequence.getCancelReason());
                Assert.assertEquals(2, localReduceCount.get());
                Assert.assertFalse(foreignSequence.isActive());
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, foreignSequence.getCancelReason());
            } finally {
                for (int i = 0, n = claimedCursors.size(); i < n; i++) {
                    final long cursor = claimedCursors.getQuick(i);
                    queue.get(cursor).clear();
                    subSeq.done(cursor);
                }
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(foreignSequence);
            }
        });
    }

    @Test
    public void testUnorderedFrameStolenByLimitedOwnerDoesNotSuspend() throws Exception {
        assertUnorderedStolenFrameMode(true, true, false);
        assertUnorderedStolenFrameMode(true, false, true);
        assertUnorderedStolenFrameMode(false, true, true);
    }

    @Test
    public void testUnorderedLaunchFailureTransfersFiberAndTaskOwnership() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final UnorderedPageFrameSequence<StatefulAtom> failedFrameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final UnorderedPageFrameSequence<StatefulAtom> replacementFrameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    runUnordered(dispatcher, failedFrameSequence, pubSeq, queue, subSeq);
                    return true;
                }
            };
            try {
                dispatcherRuntime.setRunQueueDepthForTesting(dispatcherRuntime.getRunQueueCapacity());
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));

                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNotNull(failure.get());
                TestUtils.assertContains(
                        failure.get().getMessage(),
                        "page frame fiber launch failed [result=TERMINAL]"
                );
                Assert.assertEquals(0, dispatcherRuntime.getOutstandingTaskCount());
                Assert.assertEquals(1, dispatcherRuntime.getCreatedFiberCount());
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());

                dispatcherRuntime.setRunQueueDepthForTesting(0);
                runUnordered(dispatcher, replacementFrameSequence, pubSeq, queue, subSeq);
                Assert.assertEquals(0, dispatcherRuntime.getOutstandingTaskCount());
                Assert.assertEquals(1, dispatcherRuntime.getCreatedFiberCount());
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(-1, replacementFrameSequence.getDoneLatch().getCount());
            } finally {
                dispatcherRuntime.setRunQueueDepthForTesting(0);
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
                Misc.free(failedFrameSequence);
                Misc.free(replacementFrameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testUnorderedLimitWhileOwnerStealsStopsItsSteals() throws Exception {
        assertUnorderedLimitedOwnerLeavesForeignFrames(false, true);
    }

    @Test
    public void testUnorderedLimitedOwnerLeavesForeignFramesToWorkers() throws Exception {
        assertUnorderedLimitedOwnerLeavesForeignFrames(false, false);
    }

    @Test
    public void testUnorderedLimitedOwnerReducesLocallyOnFullQueue() throws Exception {
        assertUnorderedLimitedOwnerLeavesForeignFrames(true, false);
    }

    @Test
    public void testUnorderedManagedTailCompletionPollFailureCleansWait() throws Exception {
        assertUnorderedTailCompletion(TailCompletionScenario.MANAGED_POLL_FAILURE);
    }

    @Test
    public void testUnorderedManagedTailCompletionPollsAfterWaitTeardown() throws Exception {
        assertUnorderedTailCompletion(TailCompletionScenario.MANAGED_POLL);
    }

    @Test
    public void testUnorderedManagedTailCompletionPreservesCancellationAndShutdown() throws Exception {
        assertUnorderedTailCompletion(TailCompletionScenario.MANAGED_DISPATCHER_QUIESCE);
        assertUnorderedTailCompletion(TailCompletionScenario.MANAGED_OWNER_QUIESCE);
        assertUnorderedTailCompletion(TailCompletionScenario.MANAGED_PRIMARY_CANCEL);
        assertUnorderedTailCompletion(TailCompletionScenario.MANAGED_SUPPLEMENTAL_CANCEL);
        assertUnorderedTailCompletion(TailCompletionScenario.MANAGED_TIMER_SHUTDOWN);
    }

    @Test
    public void testUnorderedOwnerHelpDoesNotBorrowOwnerState() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    2
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicReference<UnorderedPageFrameSequence<?>> observedStealingSequence = new AtomicReference<>();
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, stealingFrameSequence) -> observedStealingSequence.set(stealingFrameSequence),
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            final AtomicReference<Throwable> ownerTaskError = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    ownerTaskError.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertFalse(dispatcher.consumeUnordered(-1, queue, subSeq, frameSequence));
                    return true;
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0);
                pubSeq.done(cursor);

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                if (ownerTaskError.get() != null) {
                    throw new AssertionError(ownerTaskError.get());
                }
                Assert.assertEquals(0, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(1, dispatcherRuntime.getOutstandingTaskCount());

                Assert.assertEquals(1, dispatcherRuntime.drain(1));
                Assert.assertNull(observedStealingSequence.get());
                Assert.assertEquals(-1, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(0, dispatcherRuntime.getOutstandingTaskCount());
            } finally {
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testUnorderedOwnerInlineNormalizesReducerError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE unordered_error AS (SELECT x FROM long_sequence(1))");
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                        throw new IllegalStateException("unordered reducer failure");
                    },
                    1
            );
            try (RecordCursorFactory factory = select("SELECT * FROM unordered_error")) {
                frameSequence.of(factory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        ownerFailure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        frameSequence.dispatchAndAwait();
                        throw new AssertionError("unordered reducer error is unavailable");
                    }
                };

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertTrue(ownerFailure.get() instanceof CairoException);
                TestUtils.assertContains(
                        ownerFailure.get().getMessage(),
                        "unexpected reduce error: unordered reducer failure"
                );
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(0, dispatcherRuntime.getOutstandingTaskCount());
                Assert.assertEquals(-1, frameSequence.getDoneLatch().getCount());
            } finally {
                close(ownerRuntime);
                close(dispatcherRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testUnorderedOwnerInlineReleasesPublicationBeforeSuspend() throws Exception {
        setProperty(PropertyKey.CAIRO_UNORDERED_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 1);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE unordered_publication AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberWalWaitQueue dispatcherWaitQueue = new FiberWalWaitQueue();
            final FiberWalWaitQueue reducerWaitQueue = new FiberWalWaitQueue();
            final AtomicInteger directStealCount = new AtomicInteger();
            final WorkStealingStrategy countingStrategy = new WorkStealingStrategy() {
                @Override
                public WorkStealingStrategy of(AtomicInteger startedCounter) {
                    return this;
                }

                @Override
                public void onBeforeDirectSteal() {
                    directStealCount.incrementAndGet();
                }

                @Override
                public boolean shouldSteal(int finishedCount) {
                    return true;
                }
            };
            final FactoryProvider countingStrategyProvider = new DefaultFactoryProvider() {
                @Override
                public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                        @NotNull CairoConfiguration configuration,
                        int workerCount,
                        @NotNull StatefulAtom atom
                ) {
                    return countingStrategy;
                }
            };
            final CairoConfiguration sequenceConfiguration = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FactoryProvider getFactoryProvider() {
                    return countingStrategyProvider;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    dispatcherRuntime
            );
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    sequenceConfiguration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> park(reducerWaitQueue),
                    1
            );
            final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
            try (RecordCursorFactory factory = select("SELECT * FROM unordered_publication")) {
                frameSequence.of(factory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                Assert.assertEquals(2, frameSequence.getFrameCount());
                final FiberTask blockerTask = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        park(dispatcherWaitQueue);
                        return true;
                    }
                };
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        ownerFailure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        frameSequence.dispatchAndAwait();
                        return true;
                    }
                };

                Assert.assertSame(LaunchResult.LAUNCHED, dispatcherRuntime.launch(blockerTask));
                Assert.assertEquals(1, dispatcherRuntime.drain(1));
                Assert.assertEquals(1, dispatcherRuntime.getParkedFiberCount());

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(0, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(1, directStealCount.get());

                Assert.assertTrue(dispatcher.tryAcquirePublication());
                dispatcher.releasePublication();

                reducerWaitQueue.fire(1, false);
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertFalse(ownerTask.isDone());
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());
                Assert.assertEquals(-1, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(2, directStealCount.get());

                reducerWaitQueue.fire(1, false);
                Assert.assertEquals(1, ownerRuntime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(ownerFailure.get());
                Assert.assertEquals(-2, frameSequence.getDoneLatch().getCount());

                dispatcherWaitQueue.fire(1, false);
                Assert.assertEquals(1, dispatcherRuntime.drain(1));
            } finally {
                dispatcherWaitQueue.fire(1, false);
                reducerWaitQueue.fire(1, false);
                dispatcherRuntime.drain(8);
                close(dispatcherRuntime);
                ownerRuntime.drain(8);
                close(ownerRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    @Test
    public void testUnorderedOwnerInlineStealsForeignTaskAcrossSuspend() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicReference<Fiber> ownerFiber = new AtomicReference<>();
            final AtomicReference<Fiber> reducerFiber = new AtomicReference<>();
            final AtomicReference<UnorderedPageFrameSequence<?>> stealingSequence = new AtomicReference<>();
            final UnorderedPageFrameSequence<StatefulAtom> ownerSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final UnorderedPageFrameSequence<StatefulAtom> foreignSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, stealingFrameSequence) -> {
                        reducerFiber.set(Fiber.current());
                        stealingSequence.set(stealingFrameSequence);
                        park(waitQueue);
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    ownerFiber.set(Fiber.current());
                    Assert.assertFalse(UnorderedPageFrameReduceJob.consumeQueue(
                            queue,
                            subSeq,
                            record,
                            circuitBreaker,
                            ownerSequence
                    ));
                    return true;
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(foreignSequence, 0);
                pubSeq.done(cursor);

                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertFalse(ownerTask.isDone());
                Assert.assertEquals(1, runtime.getParkedFiberCount());
                Assert.assertEquals(0, subSeq.current());
                Assert.assertEquals(0, foreignSequence.getDoneLatch().getCount());

                waitQueue.fire(1, false);
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertSame(ownerFiber.get(), reducerFiber.get());
                Assert.assertSame(ownerSequence, stealingSequence.get());
                Assert.assertEquals(-1, foreignSequence.getDoneLatch().getCount());
            } finally {
                waitQueue.fire(1, false);
                close(runtime);
                Misc.free(circuitBreaker);
                Misc.free(record);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testUnorderedOwnerParksOnFullQueueUntilSlotFrees() throws Exception {
        assertUnorderedOwnerReleasesCarrier(true);
    }

    @Test
    public void testUnorderedOwnerYieldsOnFullQueueWithoutDispatcher() throws Exception {
        assertUnorderedOwnerReleasesCarrier(false);
    }

    @Test
    public void testUnorderedTailCompletionCanBeReused() throws Exception {
        assertUnorderedTailCompletion(TailCompletionScenario.HEALTHY_REUSE);
    }

    @Test
    public void testUnorderedTailCompletionPreservesCancellation() throws Exception {
        assertUnorderedTailCompletion(TailCompletionScenario.PRIMARY_CANCEL);
        assertUnorderedTailCompletion(TailCompletionScenario.SUPPLEMENTAL_CANCEL);
    }

    @Test
    public void testUnorderedTailCompletionPreservesShutdown() throws Exception {
        assertUnorderedTailCompletion(TailCompletionScenario.DISPATCHER_QUIESCE);
        assertUnorderedTailCompletion(TailCompletionScenario.OWNER_QUIESCE);
        assertUnorderedTailCompletion(TailCompletionScenario.TIMER_SHUTDOWN);
    }

    @Test
    public void testUnorderedTaskCreationFailureCompletesOwnership() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            final RuntimeException injected = new RuntimeException("injected page-frame task creation failure");
            try {
                final long doneBefore = frameSequence.getDoneLatch().getCount();
                circuitBreakerConfiguration = failingCircuitBreakerConfiguration(injected);
                try {
                    runUnordered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                    Assert.fail("expected injected task creation failure");
                } catch (RuntimeException th) {
                    Assert.assertSame(injected, th);
                } finally {
                    circuitBreakerConfiguration = null;
                }

                Assert.assertEquals(0, subSeq.current());
                Assert.assertEquals(doneBefore - 1, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                final Fiber fiber = runtime.tryReserveFiber();
                Assert.assertNotNull(fiber);
                runtime.releaseReservedFiber(fiber, fiber.getReservationEpoch());

                runUnordered(dispatcher, frameSequence, pubSeq, queue, subSeq);
                Assert.assertEquals(1, dispatcher.getCreatedTaskCount());
                Assert.assertEquals(doneBefore - 2, frameSequence.getDoneLatch().getCount());
            } finally {
                circuitBreakerConfiguration = null;
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    @Test
    public void testUnorderedTaskReleasesCursorBeforeParking() throws Exception {
        assertMemoryLeak(() -> {
            final FiberRuntime runtime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(
                    UnorderedPageFrameReduceTask::new,
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> park(waitQueue),
                    1
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    runtime
            );
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(frameSequence, 0);
                pubSeq.done(cursor);

                Assert.assertFalse(dispatcher.consumeUnordered(0, queue, subSeq, null));
                Assert.assertEquals(0, frameSequence.getDoneLatch().getCount());
                Assert.assertTrue(pubSeq.next() > -1);
                Assert.assertEquals(1, runtime.getParkedFiberCount());

                waitQueue.fire(1, false);
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(-1, frameSequence.getDoneLatch().getCount());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    private static void assertBrokenConnection(CairoException exception) {
        TestUtils.assertEquals("remote disconnected, query aborted", exception.getFlyweightMessage());
        Assert.assertFalse(exception.isCancellation());
        Assert.assertTrue(exception.isInterruption());
    }

    private static void close(FiberRuntime runtime) {
        runtime.beginQuiesce();
        final long deadline = System.nanoTime() + 5_000_000_000L;
        while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
            runtime.drain(8);
        }
        Assert.assertTrue(
                "fiber runtime did not close [state=" + runtime.state()
                        + ", created=" + runtime.getCreatedFiberCount()
                        + ", live=" + runtime.getLiveFiberCount()
                        + ", retained=" + runtime.getRetainedFiberCount()
                        + ", retired=" + runtime.getRetiredFiberCount()
                        + ", parked=" + runtime.getParkedFiberCount()
                        + ", mounted=" + runtime.getMountedCount()
                        + ", queued=" + runtime.getQueuedCount()
                        + ", outstanding=" + runtime.getOutstandingTaskCount()
                        + ", finalizers=" + runtime.getFinalizerCount()
                        + ']',
                runtime.awaitClosed(deadline)
        );
        runtime.closeAfterDrained();
    }

    private static void drainAll(
            PageFrameReduceDispatcher dispatcher,
            FiberRuntime ownerRuntime,
            FiberRuntime queryRuntime,
            RingQueue<PageFrameReduceTask> queue,
            MCSequence reduceSubSeq
    ) {
        int drainedCount;
        do {
            dispatcher.consumeOrdered(0, queue, reduceSubSeq, null);
            drainedCount = queryRuntime.drain(8) + ownerRuntime.drain(8);
        } while (drainedCount > 0);
    }

    private static DefaultSqlExecutionCircuitBreakerConfiguration failingCircuitBreakerConfiguration(
            RuntimeException failure
    ) {
        final AtomicBoolean isArmed = new AtomicBoolean(true);
        return new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public int getCircuitBreakerThrottle() {
                if (isArmed.compareAndSet(true, false)) {
                    throw failure;
                }
                return super.getCircuitBreakerThrottle();
            }
        };
    }

    // Collects every task in order, the way a cursor does, and fails rather than spin on a task that no thread reduces.
    private static void collectWithDeadline(PageFrameSequence<?> frameSequence, AtomicInteger collectedCount) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (collectedCount.get() < frameSequence.getFrameCount()) {
            long cursor;
            while ((cursor = frameSequence.next()) == -1) {
                Assert.assertTrue("the owner waits for a task that no thread reduces", System.nanoTime() < deadline);
                Os.pause();
            }
            frameSequence.collect(cursor, false);
            collectedCount.incrementAndGet();
        }
    }

    private static long getPublishedPageFrameTaskCount(MessageBus messageBus) {
        long count = messageBus.getUnorderedPageFrameReducePubSeq().current();
        for (int shard = 0, n = messageBus.getPageFrameReduceShardCount(); shard < n; shard++) {
            count += messageBus.getPageFrameReducePubSeq(shard).current();
        }
        return count;
    }

    private static FiberDispatchContext limitedContext(boolean isLimited) {
        return new FiberDispatchContext() {
            @Override
            public boolean isParallelWorkLimited() {
                return isLimited;
            }
        };
    }

    private static FiberTask newCollectingTask(
            PageFrameSequence<?> frameSequence,
            AtomicInteger collectedCount,
            AtomicReference<Throwable> failure
    ) {
        return new FiberTask() {
            @Override
            protected void onError(Throwable th) {
                failure.set(th);
            }

            @Override
            protected boolean runStep() {
                while (collectedCount.get() < frameSequence.getFrameCount()) {
                    long cursor;
                    while ((cursor = frameSequence.next()) == -1) {
                        Os.pause();
                    }
                    frameSequence.collect(cursor, false);
                    collectedCount.incrementAndGet();
                }
                return true;
            }
        };
    }

    private static CancellationBinding.Source newConnectionSource() {
        return new CancellationBinding.Source() {
            @Override
            public void copyCancelledFlagTo(CancellationBinding target) {
            }

            @Override
            public void statefulThrowExceptionIfTrippedNoThrottle() {
            }
        };
    }

    private static PageFrameSequence<StatefulAtom> newOrderedStealSequence(AtomicReference<Boolean> fiberMode) {
        return new SyntheticPageFrameSequence<>(
                engine,
                configuration,
                engine.getMessageBus(),
                new StatefulAtom() {
                },
                (_, _, _, _, _) -> fiberMode.set(SuspensionScope.isFiberMode()),
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                1,
                PageFrameReduceTask.TYPE_FILTER
        ) {
            @Override
            public SqlExecutionCircuitBreaker getCircuitBreaker() {
                return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            }
        };
    }

    private static UnorderedPageFrameSequence<StatefulAtom> newUnorderedStealSequence(AtomicReference<Boolean> fiberMode) {
        return new UnorderedPageFrameSequence<>(
                engine,
                configuration,
                engine.getMessageBus(),
                new StatefulAtom() {
                },
                (_, _, _, _, _, _) -> fiberMode.set(SuspensionScope.isFiberMode()),
                1
        ) {
            @Override
            public SqlExecutionCircuitBreaker getCircuitBreaker() {
                return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            }
        };
    }

    private static void openOnFiber(
            FiberRuntime runtime,
            FiberDispatchContext context,
            PageFrameSequence<StatefulAtom> frameSequence,
            RecordCursorFactory factory,
            SCSequence collectSubSeq
    ) {
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final FiberTask task = new FiberTask() {
            @Override
            protected void onError(Throwable th) {
                failure.set(th);
            }

            @Override
            protected boolean runStep() {
                try {
                    frameSequence.of(factory, sqlExecutionContext, collectSubSeq, PartitionFrameCursorFactory.ORDER_ASC);
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
                return true;
            }
        };
        Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task, context));
        Assert.assertEquals(1, runtime.drain(1));
        Assert.assertTrue(task.isDone());
        Assert.assertNull(failure.get());
    }

    private static void park(FiberWalWaitQueue waitQueue) {
        final Fiber fiber = Objects.requireNonNull(Fiber.current());
        final FiberWaitCoordinator coordinator = fiber.getWaitCoordinator();
        final long token = fiber.beginWaitBuild(1);
        FiberWalWaitRegistration registration = null;
        try {
            registration = coordinator.acquireWal(token, 1);
            if (registration.register(waitQueue) != SourceRegistrationResult.ACCEPTED) {
                throw new IllegalStateException("test wait registration failed");
            }
            final int reason = fiber.suspendWait(token);
            registration.cancel();
            if (reason != FiberWaitCoordinator.REASON_WAL) {
                throw new IllegalStateException("unexpected wait reason");
            }
        } catch (Throwable th) {
            if (registration != null) {
                registration.cancel();
            }
            coordinator.abort(token);
            coordinator.consume(token);
            throw th;
        }
    }

    private static void publish(
            MPSequence pubSeq,
            RingQueue<PageFrameReduceTask> queue,
            PageFrameSequence<?> frameSequence,
            int taskIndex
    ) {
        final long cursor = pubSeq.next();
        Assert.assertTrue(cursor > -1);
        queue.get(cursor).of(frameSequence, taskIndex, false);
        pubSeq.done(cursor);
    }

    private static void publishUnordered(
            MPSequence pubSeq,
            RingQueue<UnorderedPageFrameReduceTask> queue,
            UnorderedPageFrameSequence<?> frameSequence,
            int frameIndex
    ) {
        final long cursor = pubSeq.next();
        Assert.assertTrue(cursor > -1);
        queue.get(cursor).of(frameSequence, frameIndex);
        pubSeq.done(cursor);
    }

    // Records who reduced the frame: the owner, or a helper, which may reduce only a task that holds a helper permit. A
    // task gives its permit back after the reducer returns, and one helper runs at a time, so a helper that finds no
    // permit taken reduces a task without one.
    private static void recordReducer(
            FiberRuntime ownerRuntime,
            HelperPermitContext context,
            int frameIndex,
            IntList ownerFrames,
            IntList helperFrames,
            IntList unpermittedFrames
    ) {
        if (ownerRuntime.isCurrentFiberOwned()) {
            ownerFrames.add(frameIndex);
            return;
        }
        helperFrames.add(frameIndex);
        if (context.heldCount.get() < 1) {
            unpermittedFrames.add(frameIndex);
        }
    }

    private static void runOwner(
            FiberRuntime runtime,
            Runnable owner,
            boolean isOnFiber,
            AtomicReference<Throwable> failure
    ) {
        if (!isOnFiber) {
            owner.run();
            return;
        }
        final FiberTask ownerTask = new FiberTask() {
            @Override
            protected void onError(Throwable th) {
                failure.set(th);
            }

            @Override
            protected boolean runStep() {
                owner.run();
                return true;
            }
        };
        Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
        Assert.assertEquals(1, runtime.drain(1));
        Assert.assertTrue(ownerTask.isDone());
        Assert.assertNull(failure.get());
    }

    // Runs the owner after helpers have reduced every queued task, and every task that one of them took on, until the
    // owner finishes or 20 seconds pass. consume launches a helper for the next queued task, and answers whether it
    // launched none.
    private static void runOwnerBehindHelpers(
            FiberRuntime ownerRuntime,
            FiberTask ownerTask,
            FiberRuntime reduceRuntime,
            BooleanSupplier consume
    ) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!ownerTask.isDone() && System.nanoTime() < deadline) {
            boolean isIdle;
            do {
                isIdle = consume.getAsBoolean();
                isIdle &= reduceRuntime.drain(8) == 0;
            } while (!isIdle);
            ownerRuntime.drain(1);
        }
    }

    private static void runToCompletion(FiberRuntime runtime, FiberTask task) {
        Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!task.isDone()) {
            Assert.assertTrue("the owner did not finish", System.nanoTime() < deadline);
            runtime.drain(8);
        }
    }

    private static int parkWithCancellation(FiberWalWaitQueue waitQueue) {
        final Fiber fiber = Objects.requireNonNull(Fiber.current());
        final FiberWaitCoordinator coordinator = fiber.getWaitCoordinator();
        final FiberCancellationSignal cancellationSignal = SuspensionScope.getCancellationSignal();
        FiberCancellationSignal supplementalCancellationSignal =
                SuspensionScope.getSupplementalCancellationSignal();
        if (supplementalCancellationSignal == cancellationSignal) {
            supplementalCancellationSignal = null;
        }
        final int sourceCount = 1
                + (cancellationSignal != null ? 1 : 0)
                + (supplementalCancellationSignal != null ? 1 : 0);
        final long token = fiber.beginWaitBuild(sourceCount);
        try {
            final FiberWalWaitRegistration registration = coordinator.acquireWal(token, 1);
            if (registration.register(waitQueue) != SourceRegistrationResult.ACCEPTED) {
                throw new IllegalStateException("test wait registration failed");
            }
            if (cancellationSignal != null
                    && !coordinator.armCancellation(
                    token,
                    cancellationSignal,
                    SuspensionScope.getCancellationSignalGeneration()
            )) {
                throw new IllegalStateException("test cancellation registration failed");
            }
            if (supplementalCancellationSignal != null
                    && !coordinator.armCancellation(
                    token,
                    supplementalCancellationSignal,
                    SuspensionScope.getSupplementalCancellationSignalGeneration()
            )) {
                throw new IllegalStateException("test supplemental cancellation registration failed");
            }
            return fiber.suspendWait(token);
        } finally {
            coordinator.teardownWait(token);
        }
    }

    private static void runOrdered(
            PageFrameReduceDispatcher dispatcher,
            PageFrameSequence<?> frameSequence,
            MPSequence pubSeq,
            RingQueue<PageFrameReduceTask> queue,
            MCSequence subSeq
    ) {
        if (!dispatcher.tryAcquirePublication()) {
            throw new IllegalStateException("test dispatcher is unexpectedly quiescing");
        }
        try {
            final long cursor = pubSeq.next();
            if (cursor < 0) {
                throw new IllegalStateException("test publisher is unexpectedly blocked");
            }
            queue.get(cursor).of(frameSequence, 0, false);
            pubSeq.done(cursor);
        } finally {
            dispatcher.releasePublication();
        }
        if (dispatcher.consumeOrdered(0, queue, subSeq, null)) {
            throw new IllegalStateException("test dispatcher did not consume the task");
        }
    }

    private static void runUnordered(
            PageFrameReduceDispatcher dispatcher,
            UnorderedPageFrameSequence<?> frameSequence,
            MPSequence pubSeq,
            RingQueue<UnorderedPageFrameReduceTask> queue,
            MCSequence subSeq
    ) {
        if (!dispatcher.tryAcquirePublication()) {
            throw new IllegalStateException("test dispatcher is unexpectedly quiescing");
        }
        try {
            final long cursor = pubSeq.next();
            if (cursor < 0) {
                throw new IllegalStateException("test publisher is unexpectedly blocked");
            }
            queue.get(cursor).of(frameSequence, 0);
            pubSeq.done(cursor);
        } finally {
            dispatcher.releasePublication();
        }
        if (dispatcher.consumeUnordered(0, queue, subSeq, null)) {
            throw new IllegalStateException("test dispatcher did not consume the task");
        }
    }

    // Runs the owner until it parks, while no helper runs.
    private static void runUntilParked(FiberRuntime runtime, FiberTask task) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (runtime.getParkedFiberCount() == 0) {
            Assert.assertFalse("the owner finished without parking", task.isDone());
            Assert.assertTrue("the owner did not park", System.nanoTime() < deadline);
            runtime.drain(1);
        }
    }

    private static CairoConfiguration withWorkStealingStrategy(WorkStealingStrategy strategy) {
        final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                return strategy;
            }
        };
        return new CairoConfigurationWrapper(configuration) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return factoryProvider;
            }
        };
    }

    private void assertBatchFrameLimit(boolean isPreempted) throws Exception {
        assertMemoryLeak(() -> {
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            final FiberRuntime runtime = controller.createRuntime(2);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD), 128
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicInteger reduced = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                    engine, configuration, engine.getMessageBus(), new StatefulAtom() {
            },
                    (_, _, _, _, _) -> Assert.assertEquals(reduced.getAndIncrement() / 10, controller.getCooperativePollCount()),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD), 1, PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1;
                }
            };
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, engine.getMessageBus(), runtime);
            dispatcher.setBatchCheckRowsForTesting(10);
            dispatcher.setBatchRowBudgetForTesting(Long.MAX_VALUE);
            controller.setCooperativePollAction(() -> {
                Assert.assertEquals(controller.getCooperativePollCount() * 10, reduced.get());
                if (isPreempted && controller.getCooperativePollCount() == 1) {
                    Assert.assertTrue(Fiber.yieldForPreemption());
                }
            });
            try {
                for (int index = 0; index < 65; index++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor >= 0);
                    queue.get(cursor).of(frameSequence, index, false);
                    pubSeq.done(cursor);
                }
                final OneShotTask competitor = new OneShotTask();
                Assert.assertFalse(dispatcher.consumeOrdered(-1, queue, subSeq, null));
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(competitor));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(isPreempted ? 10 : 64, reduced.get());
                Assert.assertFalse(competitor.isDone());
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(competitor.isDone());
                if (isPreempted) {
                    Assert.assertEquals(1, runtime.drain(1));
                }
                Assert.assertEquals(64, reduced.get());
                Assert.assertEquals(63, subSeq.current());
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                Assert.assertFalse(dispatcher.consumeOrdered(-1, queue, subSeq, null));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertEquals(65, reduced.get());
                Assert.assertEquals(65, frameSequence.getReduceFinishedCounter().get());
                Assert.assertEquals(6, controller.getCooperativePollCount());
                Assert.assertTrue(frameSequence.isActive());
            } finally {
                close(runtime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
                Misc.free(queue);
            }
        });
    }

    private void assertExecutionContextAwaitReleasesCarrier(boolean hasDispatcher) throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, TimeUnit.HOURS.toMillis(1));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE suspended AS (SELECT x FROM long_sequence(1))");
            final FiberRuntime ownerRuntime = new FiberRuntime(2);
            final FiberRuntime queryRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = hasDispatcher
                    ? new PageFrameReduceDispatcher(engine, engine.getMessageBus(), queryRuntime)
                    : null;
            final PageFrameReduceDispatcher previousDispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final AtomicBoolean isFirstReduce = new AtomicBoolean(true);
            final PageFrameSequence<StatefulAtom> frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        if (isFirstReduce.compareAndSet(true, false)) {
                            park(waitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger collectedCount = new AtomicInteger();
            final AtomicInteger reducedCountOnReturn = new AtomicInteger(-1);
            final FiberTask owner = newCollectingTask(frameSequence, collectedCount, failure);
            final FiberTask waiter = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    sqlExecutionContext.awaitPageFrameSequences();
                    reducedCountOnReturn.set(frameSequence.getReduceFinishedCounter().get());
                    return true;
                }
            };
            try (RecordCursorFactory factory = select("SELECT * FROM suspended")) {
                frameSequence.of(factory, sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(owner));
                ownerRuntime.drain(8);
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(waiter));
                final Thread carrier = new Thread(() -> ownerRuntime.drain(64), "owner-carrier");
                carrier.start();
                carrier.join(5_000);
                final boolean isCarrierReleased = !carrier.isAlive();
                if (isCarrierReleased) {
                    Assert.assertFalse(waiter.isDone());
                    Assert.assertEquals(hasDispatcher ? 2 : 1, ownerRuntime.getParkedFiberCount());
                } else {
                    frameSequence.getReduceFinishedCounter().incrementAndGet();
                    carrier.join();
                    frameSequence.getReduceFinishedCounter().decrementAndGet();
                }

                waitQueue.fire(1, false);
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while ((!owner.isDone() || !waiter.isDone()) && System.nanoTime() < deadline) {
                    ownerRuntime.drain(8);
                }
                Assert.assertTrue("waiter held the only carrier behind a suspended reducer", isCarrierReleased);
                Assert.assertNull(failure.get());
                Assert.assertTrue(waiter.isDone());
                Assert.assertTrue(owner.isDone());
                Assert.assertEquals(1, reducedCountOnReturn.get());
                Assert.assertEquals(1, collectedCount.get());
            } finally {
                waitQueue.fire(1, false);
                engine.getMessageBus().setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(frameSequence);
            }
        });
    }

    // The result slot of task 1 fails to allocate. The owner throws the failure and closes, and the shard's queue then
    // takes the tasks of the next sequence: the failure leaves neither a claimed queue slot nor a counted task behind.
    // With isLocalReduce, the owner runs on a fiber of the dispatcher's own runtime, which may not publish, so it fails
    // while it reduces task 1 itself; otherwise it fails while it dispatches task 1 after task 0.
    private void assertResultSlotFailureLeavesShardUsable(boolean isLocalReduce) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        // A fresh engine takes the single shard, which both sequences then share.
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            Assert.assertEquals(1, engine.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(4, engine.getMessageBus().getPageFrameReduceQueue(0).getCycle());
            execute(compiler, "CREATE TABLE tracked AS (SELECT x FROM long_sequence(3))", sqlExecutionContext);
            final MessageBus messageBus = engine.getMessageBus();
            final FiberRuntime queryRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, queryRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final AtomicInteger instanceCount = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> failing = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> {
                        if (instanceCount.incrementAndGet() == 2) {
                            throw CairoException.nonCritical().put("test result slot failure");
                        }
                        return new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD);
                    },
                    1,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            final PageFrameSequence<StatefulAtom> following = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicReference<String> slotFailure = new AtomicReference<>();
            final AtomicInteger collectedCount = new AtomicInteger();
            messageBus.setPageFrameReduceDispatcher(isLocalReduce ? dispatcher : null);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = compiler.compile("tracked", sqlExecutionContext).getRecordCursorFactory()
            ) {
                failing.of(factory, context, null, PartitionFrameCursorFactory.ORDER_ASC);
                failing.prepareForDispatch();
                runToCompletion(queryRuntime, new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        try {
                            collectWithDeadline(failing, collectedCount);
                        } catch (CairoException e) {
                            slotFailure.set(e.getFlyweightMessage().toString());
                        }
                        // The owner counts a task as dispatched only once its result slot is bound, so await() waits
                        // for no task that will never run. A local reduce ends each task before the next one.
                        Assert.assertEquals(1, failing.getDispatchedTaskCount());
                        if (isLocalReduce) {
                            Assert.assertEquals(1, failing.getReducedTaskCount());
                        }
                        failing.await();
                        return true;
                    }
                });
                Assert.assertNull(failure.get());
                Assert.assertEquals("test result slot failure", slotFailure.get());
                // A local reduce collects task 0 first; a dispatch fails before the owner waits for task 0.
                Assert.assertEquals(isLocalReduce ? 1 : 0, collectedCount.get());
                failing.reset();

                messageBus.setPageFrameReduceDispatcher(null);
                following.of(factory, context, null, PartitionFrameCursorFactory.ORDER_ASC);
                following.prepareForDispatch();
                collectedCount.set(0);
                runToCompletion(queryRuntime, new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        collectWithDeadline(following, collectedCount);
                        return true;
                    }
                });
                Assert.assertNull(failure.get());
                Assert.assertEquals(3, collectedCount.get());
                Assert.assertEquals(0, following.getLocalReduceCount());
                following.await();
            } finally {
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(failing);
                Misc.free(following);
            }
        }, configuration, LOG));
    }

    // A fiber of the dispatcher's own runtime may not publish, so an owner on it reduces every task itself instead of
    // cancelling the query, as a quiescing dispatcher would. A completion-tracked owner reduces into its result slots,
    // a collecting one into its local task. With isFailing, the reduce of task 1 fails and the owner throws the
    // reducer's error with its type.
    private void assertOwnerOnQueryFiberReducesLocally(boolean isCompletionTracked, boolean isFailing) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tracked AS (SELECT x FROM long_sequence(2))");
            final MessageBus messageBus = engine.getMessageBus();
            final FiberRuntime queryRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, queryRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> {
                        if (isFailing && task.getTaskIndex() == 1) {
                            throw ImplicitCastException.instance().position(7).put("test failure in task 1");
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicBoolean hasFailed = new AtomicBoolean();
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = select("tracked")
            ) {
                sequence.of(factory, context, isCompletionTracked ? null : new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                sequence.prepareForDispatch();
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        for (int taskIndex = 0; taskIndex < 2; taskIndex++) {
                            final long cursor;
                            try {
                                cursor = sequence.next(2, false);
                                final PageFrameReduceTask task = sequence.getTask(cursor);
                                Assert.assertEquals(taskIndex, task.getTaskIndex());
                                // A collecting owner reads the error from the task; a completion-tracked one throws it.
                                if (task.hasError()) {
                                    Assert.assertFalse(isCompletionTracked);
                                    throw task.buildError();
                                }
                            } catch (ImplicitCastException e) {
                                Assert.assertTrue(isFailing);
                                Assert.assertEquals(1, taskIndex);
                                Assert.assertEquals(7, e.getPosition());
                                TestUtils.assertEquals("test failure in task 1", e.getFlyweightMessage());
                                hasFailed.set(true);
                                return true;
                            }
                            sequence.collect(cursor, false);
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, queryRuntime.launch(ownerTask));
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!ownerTask.isDone()) {
                    Assert.assertTrue("the owner did not finish", System.nanoTime() < deadline);
                    queryRuntime.drain(8);
                }
                Assert.assertNull(failure.get());
                Assert.assertEquals(isFailing, hasFailed.get());
                Assert.assertEquals(!isFailing, sequence.isActive());
                Assert.assertEquals(2, sequence.getLocalReduceCount());
                sequence.await();
            } finally {
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(sequence);
            }
        });
    }

    // A query fiber takes task 0 and parks in its reducer before the owner first decides whether to steal. The shard
    // holds two of the six tasks, and four workers at a threshold of one select AdaptiveWorkStealingStrategy, which
    // finds one task in flight enough to hold an owner back. The owner of a completion-tracked sequence steals without
    // asking it: it reduces task 1 and the tasks it can publish meanwhile, then parks until task 0 is reduced. A
    // stopped sequence publishes nothing more, so the owner takes task 1 off the shard without reducing it.
    private void assertCompletionTrackedOwnerBesideBusyWorker(boolean isStopped) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 2);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1);
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE busy_worker AS (SELECT x FROM long_sequence(6))", sqlExecutionContext);
            final MessageBus messageBus = engine.getMessageBus();
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            // Two query fibers: one parks in task 0 while the other reduces task 1.
            final FiberRuntime queryRuntime = new FiberRuntime(2);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, queryRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final AtomicReference<Thread> ownerCarrier = new AtomicReference<>();
            final AtomicInteger reduceCount = new AtomicInteger();
            final AtomicInteger reducedFrames = new AtomicInteger();
            final AtomicInteger ownerReducedFrames = new AtomicInteger();
            // Four workers at a threshold of one make the default factory hand out AdaptiveWorkStealingStrategy.
            final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> {
                        final int frameBit = 1 << task.getFrameIndex();
                        reduceCount.incrementAndGet();
                        reducedFrames.accumulateAndGet(frameBit, (frames, bit) -> frames | bit);
                        if (Thread.currentThread() == ownerCarrier.get()) {
                            ownerReducedFrames.accumulateAndGet(frameBit, (frames, bit) -> frames | bit);
                        }
                        if (task.getFrameIndex() == 0) {
                            park(waitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    4,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final CountDownLatch isOwnerDeciding = new CountDownLatch(1);
            final CountDownLatch isWorkerBusy = new CountDownLatch(1);
            final AtomicBoolean isHookArmed = new AtomicBoolean(true);
            final AtomicInteger collectedCount = new AtomicInteger();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicBoolean isCarrierStopped = new AtomicBoolean();
            final Thread carrier = new Thread(() -> {
                while (!isCarrierStopped.get()) {
                    if (ownerRuntime.drain(8) == 0) {
                        Os.pause();
                    }
                }
            });
            ownerCarrier.set(carrier);
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            // Runs on the owner once it published tasks 0 and 1, before it decides whether to steal.
            PageFrameSequence.setReducedCheckHookForTesting(_ -> {
                if (isHookArmed.compareAndSet(true, false)) {
                    isOwnerDeciding.countDown();
                    try {
                        Assert.assertTrue(isWorkerBusy.await(20, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            });
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = compiler.compile("busy_worker", sqlExecutionContext).getRecordCursorFactory()
            ) {
                sequence.of(factory, context, null, PartitionFrameCursorFactory.ORDER_ASC);
                sequence.prepareForDispatch();
                Assert.assertEquals(6, sequence.getTaskCount());
                final int shard = sequence.getShard();
                final RingQueue<PageFrameReduceTask> queue = messageBus.getPageFrameReduceQueue(shard);
                final MCSequence subSeq = messageBus.getPageFrameReduceSubSeq(shard);
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        while (collectedCount.get() < sequence.getFrameCount()) {
                            final long cursor = sequence.next();
                            if (cursor == -2) {
                                break;
                            }
                            if (cursor == -1) {
                                Os.pause();
                                continue;
                            }
                            sequence.collect(cursor, false);
                            collectedCount.incrementAndGet();
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                carrier.start();
                try {
                    Assert.assertTrue(isOwnerDeciding.await(20, TimeUnit.SECONDS));
                    Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                    Assert.assertEquals(1, queryRuntime.getParkedFiberCount());
                    if (isStopped) {
                        // The owner stops the sequence, as a LIMIT does.
                        sequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                    }
                    isWorkerBusy.countDown();

                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (ownerRuntime.getParkedFiberCount() != 1) {
                        Assert.assertNull(failure.get());
                        Assert.assertTrue("the owner did not park", System.nanoTime() < deadline);
                        Os.pause();
                    }
                    if (isStopped) {
                        // The owner took task 1 off the shard, which a stopped sequence does not reduce.
                        Assert.assertEquals(0, ownerReducedFrames.get());
                        Assert.assertEquals(0b1, reducedFrames.get());
                        Assert.assertEquals(1, sequence.getReducedTaskCount());
                    } else {
                        // The owner reduced task 1 itself, while task 0 is still parked in the query fiber.
                        Assert.assertEquals(0b10, ownerReducedFrames.get() & 0b11);
                        Assert.assertEquals(0b11, reducedFrames.get() & 0b11);
                    }
                    // Nothing is left in the shard for a worker to take.
                    Assert.assertTrue(dispatcher.consumeOrdered(0, queue, subSeq, null));
                } finally {
                    isWorkerBusy.countDown();
                    waitQueue.fire(1, false);
                    final long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (queryRuntime.getOutstandingTaskCount() > 0 && System.nanoTime() < drainDeadline) {
                        queryRuntime.drain(8);
                    }
                }
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!ownerTask.isDone()) {
                    Assert.assertTrue("the owner did not finish", System.nanoTime() < deadline);
                    Os.pause();
                }
                Assert.assertNull(failure.get());
                if (isStopped) {
                    Assert.assertEquals(2, collectedCount.get());
                    Assert.assertEquals(1, reduceCount.get());
                    Assert.assertEquals(0b1, reducedFrames.get());
                    Assert.assertEquals(0, ownerReducedFrames.get());
                } else {
                    Assert.assertEquals(6, collectedCount.get());
                    Assert.assertEquals(6, reduceCount.get());
                    Assert.assertEquals(0b111111, reducedFrames.get());
                    // The query fiber reduced task 0, the owner every other task.
                    Assert.assertEquals(0b111110, ownerReducedFrames.get());
                }
                sequence.await();
            } finally {
                PageFrameSequence.setReducedCheckHookForTesting(null);
                isCarrierStopped.set(true);
                if (carrier.isAlive()) {
                    carrier.join();
                }
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(sequence);
            }
        }, configuration, LOG));
    }

    // A completion-tracked owner on a fiber waits for task 1 while a query fiber reduces it, with nothing on the shard
    // left to steal: for its output, or with isClosing for the task to finish before the cursor closes. With a
    // dispatcher the owner parks until the reduce signals progress; without one it yields its carrier until the task
    // is marked reduced.
    private void assertCompletionTrackedOwnerWaitsForItsTask(boolean hasDispatcher, boolean isClosing) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tracked AS (SELECT x FROM long_sequence(2))");
            final MessageBus messageBus = engine.getMessageBus();
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberRuntime queryRuntime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, queryRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> {
                        if (task.getTaskIndex() == 1) {
                            park(waitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            final AtomicBoolean isStopped = new AtomicBoolean();
            final AtomicInteger reduced = new AtomicInteger(-1);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final Thread carrier = new Thread(() -> {
                while (!isStopped.get()) {
                    if (ownerRuntime.drain(8) == 0) {
                        Os.pause();
                    }
                }
            });
            if (hasDispatcher) {
                messageBus.setPageFrameReduceDispatcher(dispatcher);
            }
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = select("tracked")
            ) {
                sequence.of(factory, context, null, PartitionFrameCursorFactory.ORDER_ASC);
                sequence.prepareForDispatch();
                Assert.assertEquals(2, sequence.getTaskCount());

                // The owner publishes both tasks and steals task 0, the head of the queue, on this thread.
                Assert.assertEquals(0, sequence.next(2, false));
                sequence.collect(0, false);
                // A query fiber takes task 1 and parks in its reducer, so the shard holds nothing to steal.
                final int shard = sequence.getShard();
                Assert.assertFalse(dispatcher.consumeOrdered(0, messageBus.getPageFrameReduceQueue(shard), messageBus.getPageFrameReduceSubSeq(shard), null));
                Assert.assertEquals(1, queryRuntime.getParkedFiberCount());

                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        if (isClosing) {
                            // await() returns once task 1, the last one dispatched, is reduced.
                            sequence.await();
                            reduced.set(sequence.getReducedTaskCount() - 1);
                        } else {
                            reduced.set((int) sequence.next(2, false));
                        }
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                carrier.start();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                try {
                    // Without a dispatcher, each yield mounts the owner again.
                    while (hasDispatcher ? ownerRuntime.getParkedFiberCount() != 1 : ownerRuntime.getMountCount() < 3) {
                        Assert.assertNull(failure.get());
                        Assert.assertTrue("the owner did not wait for its task", System.nanoTime() < deadline);
                        Os.pause();
                    }
                    Assert.assertFalse(ownerTask.isDone());
                    Assert.assertEquals(1, sequence.getReducedTaskCount());
                } finally {
                    waitQueue.fire(1, false);
                    final long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (queryRuntime.getOutstandingTaskCount() > 0 && System.nanoTime() < drainDeadline) {
                        queryRuntime.drain(8);
                    }
                }
                while (!ownerTask.isDone()) {
                    Assert.assertTrue("the owner did not see its task reduced", System.nanoTime() < deadline);
                    Os.pause();
                }
                Assert.assertNull(failure.get());
                Assert.assertEquals(1, reduced.get());
                if (!isClosing) {
                    sequence.collect(1, false);
                }
                Assert.assertEquals(0, sequence.getLocalReduceCount());
                sequence.await();
            } finally {
                isStopped.set(true);
                if (carrier.isAlive()) {
                    carrier.join();
                }
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(sequence);
            }
        });
    }

    private void assertFiberOwnerParksWhileForeignSlotBlocksCollect(boolean isCancelled) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE blocked_collect AS (SELECT x FROM long_sequence(1))");
            final MessageBus messageBus = engine.getMessageBus();
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberRuntime queryRuntime = new FiberRuntime(1);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, queryRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final PageFrameSequence<StatefulAtom> ownerSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final PageFrameSequence<StatefulAtom> foreignSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> park(waitQueue),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }

                @Override
                public long getFrameRowCount(int frameIndex) {
                    return 1;
                }

                // Its frame goes into the owner's ring, so its progress must signal that ring.
                @Override
                public int getShard() {
                    return ownerSequence.getShard();
                }
            };
            final SCSequence collectSubSeq = new SCSequence();
            final AtomicBoolean isStopped = new AtomicBoolean();
            final AtomicLong collected = new AtomicLong(-1);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            // A carrier of its own keeps the test thread free if the owner never gives it up.
            final Thread carrier = new Thread(() -> {
                while (!isStopped.get()) {
                    if (ownerRuntime.drain(8) == 0) {
                        Os.pause();
                    }
                }
            });
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = select("blocked_collect")
            ) {
                ownerSequence.of(factory, context, collectSubSeq, PartitionFrameCursorFactory.ORDER_ASC);
                ownerSequence.prepareForDispatch();

                // The foreign frame takes the ring slot ahead of the owner's frame, so collecting has to wait for it.
                final int shard = ownerSequence.getShard();
                final RingQueue<PageFrameReduceTask> queue = messageBus.getPageFrameReduceQueue(shard);
                final MPSequence pubSeq = messageBus.getPageFrameReducePubSeq(shard);
                final MCSequence subSeq = messageBus.getPageFrameReduceSubSeq(shard);
                final long foreignCursor = pubSeq.next();
                Assert.assertTrue(foreignCursor > -1);
                queue.get(foreignCursor).of(foreignSequence, 0, false);
                pubSeq.done(foreignCursor);
                Assert.assertFalse(dispatcher.consumeOrdered(0, queue, subSeq, null));
                Assert.assertEquals(1, queryRuntime.getParkedFiberCount());

                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        collected.set(ownerSequence.next());
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                carrier.start();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                try {
                    while (ownerSequence.getReduceFinishedCounter().get() != 1 || ownerRuntime.getParkedFiberCount() != 1) {
                        Assert.assertNull(failure.get());
                        Assert.assertTrue("the owner kept its carrier while another fiber's slot blocked collection", System.nanoTime() < deadline);
                        Os.pause();
                    }
                    Assert.assertFalse(ownerTask.isDone());
                    Assert.assertEquals(0, foreignSequence.getReduceFinishedCounter().get());
                    if (isCancelled) {
                        breaker.cancel();
                        while (failure.get() == null) {
                            Assert.assertTrue("cancellation did not reach the waiting owner", System.nanoTime() < deadline);
                            Os.pause();
                        }
                        Assert.assertTrue(failure.get().toString(), failure.get() instanceof CairoException e && e.isCancellation());
                        Assert.assertEquals(0, foreignSequence.getReduceFinishedCounter().get());
                    }
                } finally {
                    // The foreign frame must finish even after a failure, or an owner that kept its carrier never stops.
                    waitQueue.fire(1, false);
                    final long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (queryRuntime.getOutstandingTaskCount() > 0 && System.nanoTime() < drainDeadline) {
                        queryRuntime.drain(8);
                    }
                }
                Assert.assertEquals(1, foreignSequence.getReduceFinishedCounter().get());
                if (!isCancelled) {
                    while (!ownerTask.isDone()) {
                        Assert.assertTrue("the owner did not wake up", System.nanoTime() < deadline);
                        Os.pause();
                    }
                    Assert.assertNull(failure.get());
                    Assert.assertTrue(collected.get() > foreignCursor);
                    Assert.assertSame(ownerSequence, queue.get(collected.get()).getFrameSequence());
                    ownerSequence.collect(collected.get(), false);
                }
                ownerSequence.await();
            } finally {
                isStopped.set(true);
                if (carrier.isAlive()) {
                    carrier.join();
                }
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(ownerSequence);
                Misc.free(foreignSequence);
            }
        });
    }

    private void assertForeignFiberCrossJoinCompletes(long expectedPublishedFrames) throws Exception {
        assertForeignFiberQueryCompletes(
                "SELECT t.k * 10 + s.k FROM t CROSS JOIN (SELECT k FROM s WHERE ct = 'u') s",
                """
                        VirtualRecord
                          functions: [t.k*10+s.k]
                            Cross Join
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                                Materialize
                                    SelectedRecord
                                        Async Filter workers: 1
                                          filter: ct=u
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: s
                        """,
                "[12,15,22,25,32,35,42,45,52,55,62,65]",
                expectedPublishedFrames
        );
    }

    private void assertForeignFiberQueryCompletes(
            String query,
            String expectedPlan,
            String expectedKeys,
            long expectedPublishedFrames
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            Assert.assertEquals(1, engine.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(4, engine.getMessageBus().getPageFrameReduceQueue(0).getCycle());
            execute(compiler, """
                    CREATE TABLE t AS (
                        SELECT x AS k, NULL::TIMESTAMP AS vt, timestamp_sequence(0, 86_400_000_000) AS ts
                        FROM long_sequence(6)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, sqlExecutionContext);
            execute(compiler, "CREATE TABLE s AS (SELECT k, 'u' AS ct FROM t WHERE k % 3 = 2)", sqlExecutionContext);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            assertQuery(query).withEngine(engine).withContext(sqlExecutionContext).noLeakCheck().assertsPlan(expectedPlan);

            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final FiberRuntime queryRuntime = new FiberRuntime(4);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    queryRuntime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final LongList keys = new LongList();
                try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                    final FiberTask ownerTask = new FiberTask() {
                        @Override
                        protected void onError(Throwable th) {
                            failure.set(th);
                        }

                        @Override
                        protected boolean runStep() {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    keys.add(cursor.getRecord().getLong(0));
                                }
                            } catch (SqlException e) {
                                throw new AssertionError(e);
                            }
                            return true;
                        }
                    };

                    final MPSequence pubSeq = engine.getMessageBus().getPageFrameReducePubSeq(0);
                    final long publishedBefore = pubSeq.current();
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                    final long deadline = System.nanoTime() + 5_000_000_000L;
                    while (!ownerTask.isDone() && System.nanoTime() < deadline) {
                        ownerRuntime.drain(8);
                        dispatcher.consumeOrdered(
                                -1,
                                engine.getMessageBus().getPageFrameReduceQueue(0),
                                engine.getMessageBus().getPageFrameReduceSubSeq(0),
                                null
                        );
                        queryRuntime.drain(8);
                    }

                    Assert.assertTrue(ownerTask.isDone());
                    Assert.assertNull(failure.get());
                    TestUtils.assertEquals(expectedKeys, keys.toString());
                    Assert.assertEquals(expectedPublishedFrames, pubSeq.current() - publishedBefore);
                    Assert.assertEquals(0, ownerRuntime.getOutstandingTaskCount());
                    Assert.assertEquals(0, queryRuntime.getOutstandingTaskCount());
                }
            } finally {
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
            }
        }, configuration, LOG));
    }

    // Runs the query in a context from the factory, and again in another with a filter that fails every row it reads.
    private void assertHelperPermits(
            FiberRuntime ownerRuntime,
            FiberRuntime reduceRuntime,
            Supplier<HelperPermitContext> contextFactory,
            String sql,
            Class<?> expectedFactoryClass,
            int sumColumnIndex,
            long expectedRowCount,
            long expectedSum
    ) throws Exception {
        final long[] rowCountAndSum = new long[2];
        Assert.assertNull(sql, runWithHelperPermits(
                ownerRuntime,
                reduceRuntime,
                contextFactory.get(),
                sql,
                expectedFactoryClass,
                sumColumnIndex,
                rowCountAndSum
        ));
        Assert.assertEquals(sql, expectedRowCount, rowCountAndSum[0]);
        Assert.assertEquals(sql, expectedSum, rowCountAndSum[1]);

        final String failingSql = sql.replace("WHERE x > 0", "WHERE x > 0 AND npe()");
        Assert.assertNotNull(failingSql, runWithHelperPermits(
                ownerRuntime,
                reduceRuntime,
                contextFactory.get(),
                failingSql,
                expectedFactoryClass,
                sumColumnIndex,
                rowCountAndSum
        ));
    }

    // Runs a filter, a stream GROUP BY and an unordered GROUP BY in contexts that grant 0 to 2 helper permits.
    private void assertHelperPermitsOnEachPath(IntFunction<HelperPermitContext> contextFactory) throws Exception {
        // npe() fails the rows it reads only in dev mode.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab AS (
                        SELECT x, x % 7 k, timestamp_sequence(0, 1_000_000) ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts)
                    """);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final FiberRuntime ownerRuntime = new RecordingFiberDispatchController().createRuntime(1);
            final FiberRuntime reduceRuntime = new FiberRuntime(4);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    reduceRuntime
            );
            try {
                engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                for (int permitLimit = 0; permitLimit < 3; permitLimit++) {
                    // x runs from 1 to 1_000 at one row a second: 1_000 rows that add up to 500_500, 17 one-minute
                    // buckets and 7 values of x % 7.
                    final int limit = permitLimit;
                    assertHelperPermits(
                            ownerRuntime,
                            reduceRuntime,
                            () -> contextFactory.apply(limit),
                            "SELECT * FROM tab WHERE x > 0",
                            AsyncFilteredRecordCursorFactory.class,
                            0,
                            1_000,
                            500_500
                    );
                    assertHelperPermits(
                            ownerRuntime,
                            reduceRuntime,
                            () -> contextFactory.apply(limit),
                            "SELECT ts, count() FROM tab WHERE x > 0 SAMPLE BY 1m",
                            AsyncStreamGroupByRecordCursorFactory.class,
                            1,
                            17,
                            1_000
                    );
                    assertHelperPermits(
                            ownerRuntime,
                            reduceRuntime,
                            () -> contextFactory.apply(limit),
                            "SELECT k, count() FROM tab WHERE x > 0 GROUP BY k",
                            AsyncGroupByRecordCursorFactory.class,
                            1,
                            7,
                            1_000
                    );
                }
            } finally {
                close(ownerRuntime);
                close(reduceRuntime);
                Misc.free(dispatcher);
                engine.getMessageBus().setPageFrameReduceDispatcher(null);
            }
        });
    }

    // An owner under a CPU limit takes no frame of another query from its shard, which it would reduce on its group's
    // grant. It waits for workers to reduce the tasks it published or, when its group keeps parallel work local, reduces
    // every frame itself. With isLimitedWhileStealing, the owner starts without a limit, which appears while it reduces
    // the first of two frames of another query that it steals: it leaves the second to the workers.
    private void assertLimitedOwnerLeavesForeignFrames(boolean isLocal, boolean isLimitedWhileStealing) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE limited_owner AS (SELECT x FROM long_sequence(3))", sqlExecutionContext);
            final MessageBus messageBus = engine.getMessageBus();
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            final FiberRuntime ownerRuntime = controller.createRuntime(1);
            final FiberRuntime reduceRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, reduceRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final AtomicBoolean isLimited = new AtomicBoolean(!isLimitedWhileStealing);
            final AtomicInteger foreignReduceCount = new AtomicInteger();
            final AtomicInteger limitedForeignReduceCount = new AtomicInteger();
            final AtomicInteger ownerStealCount = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> foreignSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        foreignReduceCount.incrementAndGet();
                        if (Fiber.isDispatchLimited()) {
                            limitedForeignReduceCount.incrementAndGet();
                        }
                        if (ownerRuntime.isCurrentFiberOwned()) {
                            ownerStealCount.incrementAndGet();
                            isLimited.set(true);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final AtomicInteger ownerReduceCount = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> ownerSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> ownerReduceCount.incrementAndGet(),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final AtomicInteger collectedCount = new AtomicInteger();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = compiler.compile("limited_owner", sqlExecutionContext).getRecordCursorFactory()
            ) {
                ownerSequence.of(factory, context, null, PartitionFrameCursorFactory.ORDER_ASC);
                ownerSequence.prepareForDispatch();
                Assert.assertEquals(3, ownerSequence.getTaskCount());
                final int shard = ownerSequence.getShard();
                final RingQueue<PageFrameReduceTask> queue = messageBus.getPageFrameReduceQueue(shard);
                final MPSequence pubSeq = messageBus.getPageFrameReducePubSeq(shard);
                final MCSequence subSeq = messageBus.getPageFrameReduceSubSeq(shard);
                final int foreignTaskCount = isLimitedWhileStealing ? 2 : 1;
                long foreignCursor = -1;
                for (int i = 0; i < foreignTaskCount; i++) {
                    foreignCursor = pubSeq.next();
                    Assert.assertTrue(foreignCursor > -1);
                    queue.get(foreignCursor).of(foreignSequence, 0, false);
                    pubSeq.done(foreignCursor);
                }
                final FiberTask ownerTask = newCollectingTask(ownerSequence, collectedCount, failure);
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask, new FiberDispatchContext() {
                    @Override
                    public boolean isParallelWorkLimited() {
                        return isLimited.get();
                    }

                    @Override
                    public boolean isParallelWorkLocal() {
                        return isLocal;
                    }
                }));
                // The owner runs before any worker, with the foreign frames at the head of its shard.
                ownerRuntime.drain(1);
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!ownerTask.isDone() || foreignReduceCount.get() < foreignTaskCount) {
                    Assert.assertTrue(System.nanoTime() < deadline);
                    dispatcher.consumeOrdered(0, queue, subSeq, null);
                    reduceRuntime.drain(8);
                    ownerRuntime.drain(1);
                }
                Assert.assertNull(failure.get());
                Assert.assertEquals("the limited owner reduced another query's frame", 0, limitedForeignReduceCount.get());
                Assert.assertEquals(foreignTaskCount, foreignReduceCount.get());
                Assert.assertEquals("frames the owner stole", isLimitedWhileStealing ? 1 : 0, ownerStealCount.get());
                Assert.assertEquals(3, collectedCount.get());
                Assert.assertEquals(3, ownerReduceCount.get());
                if (isLocal) {
                    Assert.assertEquals("the owner published a task", foreignCursor, pubSeq.current());
                }
            } finally {
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(reduceRuntime);
                Misc.free(dispatcher);
                Misc.free(ownerSequence);
                Misc.free(foreignSequence);
            }
        }, configuration, LOG));
    }

    // Runs a completion-tracked query of three one-row frames. Its owner is under a CPU limit, so it does not steal,
    // and its context grants at most permitLimit helper permits. foreignTaskCount tasks of another query wait in the
    // shard's queue, which has four slots. The owner runs until it parks, having published task 0, before any helper
    // runs; from then on, helpers end every queued task before the owner runs again. Helpers reduce every task, each
    // while the task holds a permit, and every permit comes back.
    private void assertOrderedHelperPermits(
            int laneCount,
            int permitLimit,
            int foreignTaskCount,
            int expectedGrantedCountAtPark,
            int expectedGrantedCount
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            execute(compiler, "CREATE TABLE ordered_permits AS (SELECT x FROM long_sequence(3))", sqlExecutionContext);
            final MessageBus messageBus = engine.getMessageBus();
            final FiberRuntime ownerRuntime = new RecordingFiberDispatchController().createRuntime(1);
            // A helper that goes on from another query's task to the owner's switches to the owner's dispatch context,
            // which takes a runtime with a dispatch controller.
            final FiberRuntime reduceRuntime = new RecordingFiberDispatchController().createRuntime(1);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, reduceRuntime);
            final PageFrameReduceDispatcher previousDispatcher = messageBus.getPageFrameReduceDispatcher();
            final HelperPermitContext context = new HelperPermitContext(permitLimit, true);
            final AtomicInteger foreignReduceCount = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> foreignSequence = new SyntheticPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> foreignReduceCount.incrementAndGet(),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            ) {
                @Override
                public SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
                }
            };
            final IntList helperFrames = new IntList();
            final IntList ownerFrames = new IntList();
            final IntList unpermittedFrames = new IntList();
            final PageFrameSequence<StatefulAtom> ownerSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> recordReducer(
                            ownerRuntime,
                            context,
                            task.getFrameIndex(),
                            ownerFrames,
                            helperFrames,
                            unpermittedFrames
                    ),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            ownerSequence.setLaneCount(laneCount);
            final AtomicInteger collectedCount = new AtomicInteger();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, new DefaultSqlExecutionCircuitBreakerConfiguration());
                    SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = compiler.compile("ordered_permits", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final RingQueue<PageFrameReduceTask> queue = messageBus.getPageFrameReduceQueue(0);
                final MPSequence pubSeq = messageBus.getPageFrameReducePubSeq(0);
                final MCSequence subSeq = messageBus.getPageFrameReduceSubSeq(0);
                for (int i = 0; i < foreignTaskCount; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(foreignSequence, 0, false);
                    pubSeq.done(cursor);
                }
                final long publishedBefore = pubSeq.current();
                final FiberTask ownerTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        failure.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        // The sequence takes its helper permits from the dispatch context of the Fiber that opens it.
                        try {
                            ownerSequence.of(factory, executionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                        } catch (SqlException e) {
                            throw new AssertionError(e);
                        }
                        ownerSequence.prepareForDispatch();
                        while (collectedCount.get() < ownerSequence.getFrameCount()) {
                            final long cursor = ownerSequence.next();
                            Assert.assertTrue("the owner could not park", cursor > -1);
                            ownerSequence.collect(cursor, false);
                            collectedCount.incrementAndGet();
                        }
                        ownerSequence.await();
                        return true;
                    }
                };
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask, context));
                try {
                    runUntilParked(ownerRuntime, ownerTask);
                    Assert.assertNull(failure.get());
                    Assert.assertEquals("the owner published task 0 only", 1, pubSeq.current() - publishedBefore);
                    Assert.assertEquals("a task that no helper holds kept a helper permit", 1, context.heldCount.get());
                    Assert.assertEquals(expectedGrantedCountAtPark, context.grantedCount.get());
                } finally {
                    // Ends the query after a failed assertion too, which closing the sequence would hide otherwise.
                    runOwnerBehindHelpers(
                            ownerRuntime,
                            ownerTask,
                            reduceRuntime,
                            () -> dispatcher.consumeOrdered(-1, queue, subSeq, null)
                    );
                }
                Assert.assertTrue("the owner did not finish", ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(
                        "a helper reduced a task without a helper permit",
                        "[]",
                        unpermittedFrames.toString()
                );
                Assert.assertEquals("[0,1,2]", helperFrames.toString());
                Assert.assertEquals("[]", ownerFrames.toString());
                Assert.assertEquals(3, collectedCount.get());
                Assert.assertEquals("the owner published every task", 3, pubSeq.current() - publishedBefore);
                Assert.assertEquals(foreignTaskCount, foreignReduceCount.get());
                Assert.assertEquals(0, context.heldCount.get());
                Assert.assertEquals(0, context.overReleaseCount.get());
                Assert.assertEquals(expectedGrantedCount, context.grantedCount.get());
            } finally {
                messageBus.setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(reduceRuntime);
                Misc.free(dispatcher);
                Misc.free(ownerSequence);
                Misc.free(foreignSequence);
            }
        }, configuration, LOG));
    }

    private void assertOrderedOwnerReleasesCarrier(boolean hasDispatcher) throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, TimeUnit.HOURS.toMillis(1));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE suspended AS (SELECT x FROM long_sequence(1))");
            execute("""
                    CREATE TABLE waiting AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) AS ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalQueue();

            final FiberRuntime ownerRuntime = new FiberRuntime(2);
            final FiberRuntime queryRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = hasDispatcher
                    ? new PageFrameReduceDispatcher(engine, engine.getMessageBus(), queryRuntime)
                    : null;
            final PageFrameReduceDispatcher previousDispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final AtomicBoolean isFirstReduce = new AtomicBoolean(true);
            final PageFrameSequence<StatefulAtom> suspendedSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        if (isFirstReduce.compareAndSet(true, false)) {
                            park(waitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final PageFrameSequence<StatefulAtom> waitingSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger suspendedCollectedCount = new AtomicInteger();
            final AtomicInteger waitingCollectedCount = new AtomicInteger();
            final FiberTask suspendedOwner = newCollectingTask(suspendedSequence, suspendedCollectedCount, failure);
            final FiberTask waitingOwner = newCollectingTask(waitingSequence, waitingCollectedCount, failure);
            try (
                    RecordCursorFactory suspendedFactory = select("SELECT * FROM suspended");
                    RecordCursorFactory waitingFactory = select("SELECT * FROM waiting")
            ) {
                sqlExecutionContext.getAsyncRandom().reset(42, 42);
                suspendedSequence.of(suspendedFactory, sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                suspendedSequence.prepareForDispatch();
                sqlExecutionContext.getAsyncRandom().reset(42, 42);
                waitingSequence.of(waitingFactory, sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                waitingSequence.prepareForDispatch();
                final int shard = waitingSequence.getShard();
                Assert.assertEquals(shard, suspendedSequence.getShard());
                Assert.assertEquals(1, suspendedSequence.getFrameCount());
                Assert.assertEquals(2, waitingSequence.getFrameCount());
                final long suspendedCursor = engine.getMessageBus().getPageFrameReducePubSeq(shard).current() + 1;

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(suspendedOwner));
                ownerRuntime.drain(8);
                Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());

                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(waitingOwner));
                final Thread carrier = new Thread(() -> ownerRuntime.drain(64), "owner-carrier");
                carrier.start();
                carrier.join(5_000);
                final boolean isCarrierReleased = !carrier.isAlive();
                if (isCarrierReleased) {
                    Assert.assertFalse(waitingOwner.isDone());
                    Assert.assertEquals(hasDispatcher ? 2 : 1, ownerRuntime.getParkedFiberCount());
                } else {
                    engine.getMessageBus().getPageFrameReduceSubSeq(shard).done(suspendedCursor);
                    carrier.join();
                }

                waitQueue.fire(1, false);
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while ((!suspendedOwner.isDone() || !waitingOwner.isDone()) && System.nanoTime() < deadline) {
                    ownerRuntime.drain(8);
                }
                Assert.assertTrue("waiting owner held the only carrier behind a suspended reducer", isCarrierReleased);
                Assert.assertNull(failure.get());
                Assert.assertTrue(suspendedOwner.isDone());
                Assert.assertTrue(waitingOwner.isDone());
                Assert.assertEquals(1, suspendedCollectedCount.get());
                Assert.assertEquals(2, waitingCollectedCount.get());
            } finally {
                engine.getMessageBus().setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(waitingSequence);
                Misc.free(suspendedSequence);
            }
        });
    }

    private void assertOrderedStolenFrameMode(boolean isLimited, boolean isForeign, boolean isFiberModeExpected) throws Exception {
        assertMemoryLeak(() -> {
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            final FiberRuntime runtime = controller.createRuntime(1);
            final RingQueue<PageFrameReduceTask> queue = new RingQueue<>(
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1
            );
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicReference<Boolean> fiberMode = new AtomicReference<>();
            final PageFrameSequence<StatefulAtom> ownerSequence = newOrderedStealSequence(fiberMode);
            final PageFrameSequence<StatefulAtom> foreignSequence = newOrderedStealSequence(fiberMode);
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertFalse(PageFrameReduceJob.consumeQueue(queue, subSeq, record, circuitBreaker, ownerSequence));
                    return true;
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(isForeign ? foreignSequence : ownerSequence, 0, false);
                pubSeq.done(cursor);
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask, limitedContext(isLimited)));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(isFiberModeExpected, fiberMode.get());
            } finally {
                close(runtime);
                Misc.free(circuitBreaker);
                Misc.free(record);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(queue);
            }
        });
    }

    private void assertOwnerWakesBehindForeignFrame(
            CairoConfiguration waitingConfiguration,
            BlockedOwnerSetup setup
    ) throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, TimeUnit.HOURS.toMillis(1));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE suspended AS (SELECT x FROM long_sequence(1))");
            execute("""
                    CREATE TABLE waiting AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) AS ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalQueue();

            final FiberRuntime ownerRuntime = new FiberRuntime(2);
            final FiberRuntime queryRuntime = new FiberRuntime(2);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                    engine,
                    engine.getMessageBus(),
                    queryRuntime
            );
            final PageFrameReduceDispatcher previousDispatcher = engine.getMessageBus().getPageFrameReduceDispatcher();
            engine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
            final FiberWalWaitQueue waitQueue = new FiberWalWaitQueue();
            final AtomicBoolean isFirstReduce = new AtomicBoolean(true);
            final PageFrameSequence<StatefulAtom> suspendedSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        if (isFirstReduce.compareAndSet(true, false)) {
                            park(waitQueue);
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final PageFrameSequence<StatefulAtom> waitingSequence = new PageFrameSequence<>(
                    engine,
                    waitingConfiguration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger suspendedCollectedCount = new AtomicInteger();
            final FiberTask suspendedOwner = newCollectingTask(suspendedSequence, suspendedCollectedCount, failure);
            try (
                    RecordCursorFactory suspendedFactory = select("SELECT * FROM suspended");
                    RecordCursorFactory waitingFactory = select("SELECT * FROM waiting")
            ) {
                sqlExecutionContext.getAsyncRandom().reset(42, 42);
                suspendedSequence.of(suspendedFactory, sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                suspendedSequence.prepareForDispatch();
                sqlExecutionContext.getAsyncRandom().reset(42, 42);
                waitingSequence.of(waitingFactory, sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                waitingSequence.prepareForDispatch();
                final int shard = waitingSequence.getShard();
                Assert.assertEquals(shard, suspendedSequence.getShard());
                Assert.assertEquals(2, waitingSequence.getFrameCount());
                final RingQueue<PageFrameReduceTask> queue = engine.getMessageBus().getPageFrameReduceQueue(shard);
                final MCSequence reduceSubSeq = engine.getMessageBus().getPageFrameReduceSubSeq(shard);
                FiberTask waitingOwner = null;
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(suspendedOwner));
                    ownerRuntime.drain(8);
                    Assert.assertEquals(1, ownerRuntime.getParkedFiberCount());

                    waitingOwner = setup.start(dispatcher, ownerRuntime, queryRuntime, waitingSequence, queue, reduceSubSeq, failure);
                    Assert.assertNull(failure.get());
                    Assert.assertFalse(waitingOwner.isDone());
                    Assert.assertEquals(2, ownerRuntime.getParkedFiberCount());

                    waitQueue.fire(1, false);
                    drainAll(dispatcher, ownerRuntime, queryRuntime, queue, reduceSubSeq);
                    Assert.assertNull(failure.get());
                    Assert.assertTrue(suspendedOwner.isDone());
                    Assert.assertTrue("owner behind the finished frame was not woken", waitingOwner.isDone());
                } finally {
                    waitQueue.fire(1, false);
                    final long deadline = System.nanoTime() + 5_000_000_000L;
                    while ((!suspendedOwner.isDone() || waitingOwner != null && !waitingOwner.isDone())
                            && System.nanoTime() < deadline) {
                        dispatcher.signalProgressForTesting(waitingSequence);
                        drainAll(dispatcher, ownerRuntime, queryRuntime, queue, reduceSubSeq);
                    }
                }
            } finally {
                engine.getMessageBus().setPageFrameReduceDispatcher(previousDispatcher);
                close(ownerRuntime);
                close(queryRuntime);
                Misc.free(dispatcher);
                Misc.free(waitingSequence);
                Misc.free(suspendedSequence);
            }
        });
    }

    private void assertProgressBeforeTimer(boolean isSequenceWait, ProgressBeforeTimerScenario scenario) throws Exception {
        assertMemoryLeak(() -> {
            final TimerShards progressTimerShards = new TimerShards(1, "test-progress-before-timer", LOG);
            final CairoConfiguration timerConfiguration = new CairoConfigurationWrapper(configuration) {
                @Override
                public long getQueryContinuationWakeIntervalMillis() {
                    return TimeUnit.HOURS.toMillis(1);
                }
            };
            try {
                progressTimerShards.start();
                try (CairoEngine testEngine = new CairoEngine(timerConfiguration) {
                    @Override
                    public TimerShards getTimerShards() {
                        return progressTimerShards;
                    }
                }) {
                    // Keep the dispatcher's runtime open when the HTTP-like owner's admission closes.
                    final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
                    final FiberRuntime ownerRuntime = new FiberRuntime(1);
                    try (
                            PageFrameSequence<StatefulAtom> frameSequence = new SyntheticPageFrameSequence<>(
                                    testEngine,
                                    timerConfiguration,
                                    testEngine.getMessageBus(),
                                    new StatefulAtom() {
                                    },
                                    (_, _, _, _, _) -> {
                                    },
                                    () -> new PageFrameReduceTask(timerConfiguration, MemoryTag.NATIVE_OFFLOAD),
                                    1,
                                    PageFrameReduceTask.TYPE_FILTER
                            );
                            PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                                    testEngine,
                                    testEngine.getMessageBus(),
                                    dispatcherRuntime
                            )
                    ) {
                        final AtomicInteger primaryRegistrations = new AtomicInteger();
                        final AtomicInteger supplementalRegistrations = new AtomicInteger();
                        final FiberCancellationSignal cancellationSignal = new FiberCancellationSignal(() -> {
                            primaryRegistrations.incrementAndGet();
                            if (scenario == ProgressBeforeTimerScenario.TIMER_SHUTDOWN_DURING_REGISTRATION) {
                                // Cancellation registration runs before timer registration in both overloads.
                                progressTimerShards.shutdown();
                            }
                        });
                        final FiberCancellationSignal supplementalSignal = new FiberCancellationSignal(
                                supplementalRegistrations::incrementAndGet
                        );
                        final AtomicReference<Throwable> failure = new AtomicReference<>();
                        final FiberTask ownerTask = new FiberTask() {
                            @Override
                            protected void onError(Throwable th) {
                                failure.set(th);
                            }

                            @Override
                            protected boolean runStep() {
                                final long sequenceVersion = frameSequence.getProgressVersion();
                                final long globalVersion = dispatcher.getProgressVersion();
                                dispatcher.signalProgressForTesting(frameSequence);
                                switch (scenario) {
                                    case PRIMARY_CANCEL -> cancellationSignal.cancel();
                                    case RUNTIME_QUIESCE -> ownerRuntime.beginQuiesce();
                                    case SUPPLEMENTAL_CANCEL -> supplementalSignal.cancel();
                                    case TIMER_SHUTDOWN -> progressTimerShards.shutdown();
                                    default -> {
                                    }
                                }
                                final int reason = isSequenceWait
                                        ? dispatcher.awaitProgress(
                                        frameSequence,
                                        sequenceVersion,
                                        globalVersion,
                                        cancellationSignal,
                                        supplementalSignal
                                )
                                        : dispatcher.awaitProgress(globalVersion, cancellationSignal);
                                final int expectedReason = switch (scenario) {
                                    case PRIMARY_CANCEL, SUPPLEMENTAL_CANCEL -> FiberWaitCoordinator.REASON_CANCEL;
                                    case RUNTIME_QUIESCE, TIMER_SHUTDOWN, TIMER_SHUTDOWN_DURING_REGISTRATION ->
                                            FiberWaitCoordinator.REASON_SHUTDOWN;
                                };
                                Assert.assertEquals(expectedReason, reason);
                                final FiberWaitCoordinator coordinator = Objects.requireNonNull(Fiber.current()).getWaitCoordinator();
                                Assert.assertEquals(0, coordinator.currentToken());
                                Assert.assertFalse(coordinator.hasInFlightRegistrations());
                                return true;
                            }
                        };
                        try {
                            Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                            Assert.assertEquals(1, ownerRuntime.drain(1));
                            Assert.assertTrue(ownerTask.isDone());
                            Assert.assertNull(failure.get());
                            Assert.assertEquals(0, ownerRuntime.getParkedFiberCount());
                            Assert.assertEquals(0, ownerRuntime.getOutstandingTaskCount());
                            Assert.assertEquals(0, progressTimerShards.size());
                            final int expectedRegistrations = scenario == ProgressBeforeTimerScenario.RUNTIME_QUIESCE ? 0 : 1;
                            Assert.assertEquals(expectedRegistrations, primaryRegistrations.get());
                            Assert.assertEquals(isSequenceWait ? expectedRegistrations : 0, supplementalRegistrations.get());
                            Assert.assertEquals(FiberRuntimeState.OPEN, dispatcherRuntime.state());
                            // Reset rejects leaked cancellation registrations even when no park occurred.
                            cancellationSignal.reset();
                            supplementalSignal.reset();
                        } finally {
                            try {
                                close(ownerRuntime);
                            } finally {
                                close(dispatcherRuntime);
                            }
                        }
                    }
                }
            } finally {
                progressTimerShards.shutdown();
            }
        });
    }

    // The policy that made the owner refuse publication is gone by the time anyone could ask again.
    private void assertPublicationRefusalSurvivesPolicyChange(
            FiberRuntime ownerRuntime,
            FiberRuntime reduceRuntime,
            String sql,
            Class<?> expectedFactoryClass
    ) throws Exception {
        final AtomicInteger localAnswers = new AtomicInteger(1);
        final FiberDispatchContext context = new FiberDispatchContext() {
            @Override
            public boolean isParallelWorkLocal() {
                return localAnswers.getAndDecrement() > 0;
            }
        };
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicInteger rowCount = new AtomicInteger();
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            TestUtils.assertFactoryInTree(factory, expectedFactoryClass);
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            rowCount.incrementAndGet();
                        }
                    } catch (SqlException e) {
                        throw new AssertionError(e);
                    }
                    return true;
                }
            };

            Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask, context));
            final long deadline = System.nanoTime() + 5_000_000_000L;
            while (!ownerTask.isDone() && System.nanoTime() < deadline) {
                ownerRuntime.drain(8);
                reduceRuntime.drain(8);
            }

            Assert.assertTrue(ownerTask.isDone());
            Assert.assertNull(failure.get());
            Assert.assertTrue("the owner was never refused", localAnswers.get() <= 0);
            Assert.assertEquals(1000, rowCount.get());
        }
    }

    private void assertQueryCancelledByQuiesce(String sql) throws SqlException {
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            Assert.fail("query over a quiescing dispatcher must cancel");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
        }
    }

    // Runs the query on an owner fiber in the context, with helpers taking every task the owner publishes, and returns
    // the query's failure, if any. Checks the tasks the owner published against the permits it took, and that every
    // permit comes back.
    private @Nullable Throwable runWithHelperPermits(
            FiberRuntime ownerRuntime,
            FiberRuntime reduceRuntime,
            HelperPermitContext context,
            String sql,
            Class<?> expectedFactoryClass,
            int sumColumnIndex,
            long[] rowCountAndSum
    ) throws Exception {
        final MessageBus messageBus = engine.getMessageBus();
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        rowCountAndSum[0] = 0;
        rowCountAndSum[1] = 0;
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            TestUtils.assertFactoryInTree(factory, expectedFactoryClass);
            final long publishedBefore = getPublishedPageFrameTaskCount(messageBus);
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rowCountAndSum[0]++;
                            rowCountAndSum[1] += record.getLong(sumColumnIndex);
                        }
                    } catch (SqlException e) {
                        throw new AssertionError(e);
                    }
                    return true;
                }
            };
            Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask, context));
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!ownerTask.isDone()) {
                Assert.assertTrue(sql, System.nanoTime() < deadline);
                ownerRuntime.drain(8);
                for (int shard = 0, n = messageBus.getPageFrameReduceShardCount(); shard < n; shard++) {
                    dispatcher.consumeOrdered(
                            -1,
                            messageBus.getPageFrameReduceQueue(shard),
                            messageBus.getPageFrameReduceSubSeq(shard),
                            null
                    );
                }
                dispatcher.consumeUnordered(
                        -1,
                        messageBus.getUnorderedPageFrameReduceQueue(),
                        messageBus.getUnorderedPageFrameReduceSubSeq(),
                        null
                );
                reduceRuntime.drain(8);
            }
            Assert.assertEquals(sql, 0, context.heldCount.get());
            Assert.assertEquals(sql, 0, context.overReleaseCount.get());
            context.assertPublished(sql, getPublishedPageFrameTaskCount(messageBus) - publishedBefore);
            return failure.get();
        }
    }

    // Runs the query on a fiber of the dispatcher's runtime, which reduces every frame locally, and
    // returns its rows.
    private String assertSameRuntimeQueryReducesLocally(
            FiberRuntime runtime,
            PageFrameReduceDispatcher dispatcher,
            String sql,
            Class<?> expectedFactoryClass
    ) throws Exception {
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicInteger rowCount = new AtomicInteger();
        final StringSink rows = new StringSink();
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            TestUtils.assertFactoryInTree(factory, expectedFactoryClass);
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            rowCount.incrementAndGet();
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), rows);
                        }
                    } catch (SqlException e) {
                        throw new AssertionError(e);
                    }
                    return true;
                }
            };

            Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask));
            final long deadline = System.nanoTime() + 5_000_000_000L;
            while (!ownerTask.isDone() && System.nanoTime() < deadline) {
                runtime.drain(8);
            }

            Assert.assertTrue(ownerTask.isDone());
            Assert.assertNull(failure.get());
            Assert.assertEquals(1000, rowCount.get());
            Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            Assert.assertEquals(0, runtime.getParkedFiberCount());
            Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
        }
        return rows.toString();
    }

    // The parallel hash join inside a compiled query, or null when the query does not run it.
    private static AsyncHashJoinRecordCursorFactory findHashJoin(RecordCursorFactory factory) {
        for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
            if (current instanceof AsyncHashJoinRecordCursorFactory join) {
                return join;
            }
        }
        return null;
    }

    // As assertLimitedOwnerLeavesForeignFrames(), for an unordered query: the owner waits for the frames it published,
    // and reduces a frame itself when the queue has no room for it. isLimitedWhileStealing works as there.
    private void assertUnorderedLimitedOwnerLeavesForeignFrames(
            boolean isQueueFull,
            boolean isLimitedWhileStealing
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE unordered_limited AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final MessageBusImpl messageBus = new MessageBusImpl(new CairoConfigurationWrapper(configuration) {
                @Override
                public int getUnorderedPageFrameReduceQueueCapacity() {
                    return 4;
                }
            });
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            final FiberRuntime ownerRuntime = controller.createRuntime(1);
            final FiberRuntime reduceRuntime = new FiberRuntime(4);
            final PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(engine, messageBus, reduceRuntime);
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            final RingQueue<UnorderedPageFrameReduceTask> queue = messageBus.getUnorderedPageFrameReduceQueue();
            final MPSequence pubSeq = messageBus.getUnorderedPageFrameReducePubSeq();
            final MCSequence subSeq = messageBus.getUnorderedPageFrameReduceSubSeq();
            final AtomicInteger ownerReduceCount = new AtomicInteger();
            final UnorderedPageFrameSequence<StatefulAtom> ownerSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> ownerReduceCount.incrementAndGet(),
                    1
            );
            final AtomicBoolean isLimited = new AtomicBoolean(!isLimitedWhileStealing);
            final AtomicInteger foreignReduceCount = new AtomicInteger();
            final AtomicInteger limitedForeignReduceCount = new AtomicInteger();
            final AtomicInteger ownerStealCount = new AtomicInteger();
            final UnorderedPageFrameSequence<StatefulAtom> foreignSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                        foreignReduceCount.incrementAndGet();
                        if (Fiber.isDispatchLimited()) {
                            limitedForeignReduceCount.incrementAndGet();
                        }
                        if (ownerRuntime.isCurrentFiberOwned()) {
                            ownerStealCount.incrementAndGet();
                            isLimited.set(true);
                        }
                    },
                    1
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    ownerSequence.dispatchAndAwait();
                    return true;
                }
            };
            try (
                    RecordCursorFactory ownerFactory = select("SELECT * FROM unordered_limited");
                    RecordCursorFactory foreignFactory = select("SELECT * FROM unordered_limited")
            ) {
                ownerSequence.of(ownerFactory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                ownerSequence.prepareForDispatch();
                Assert.assertEquals(2, ownerSequence.getFrameCount());
                foreignSequence.of(foreignFactory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                foreignSequence.prepareForDispatch();
                final int foreignTaskCount = isQueueFull ? queue.getCycle() : isLimitedWhileStealing ? 2 : 1;
                for (int i = 0; i < foreignTaskCount; i++) {
                    final long cursor = pubSeq.next();
                    Assert.assertTrue(cursor > -1);
                    queue.get(cursor).of(foreignSequence, 0);
                    pubSeq.done(cursor);
                }
                Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask, new FiberDispatchContext() {
                    @Override
                    public boolean isParallelWorkLimited() {
                        return isLimited.get();
                    }
                }));
                // The owner runs before any worker, with foreign frames at the head of the queue.
                ownerRuntime.drain(1);
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!ownerTask.isDone() || foreignReduceCount.get() < foreignTaskCount) {
                    Assert.assertTrue(System.nanoTime() < deadline);
                    dispatcher.consumeUnordered(-1, queue, subSeq, null);
                    reduceRuntime.drain(8);
                    ownerRuntime.drain(1);
                }
                Assert.assertNull(failure.get());
                Assert.assertEquals("the limited owner reduced another query's frame", 0, limitedForeignReduceCount.get());
                Assert.assertEquals(foreignTaskCount, foreignReduceCount.get());
                Assert.assertEquals("frames the owner stole", isLimitedWhileStealing ? 1 : 0, ownerStealCount.get());
                Assert.assertEquals(2, ownerReduceCount.get());
                if (isQueueFull) {
                    Assert.assertEquals("the owner published a frame", foreignTaskCount - 1, pubSeq.current());
                }
            } finally {
                close(ownerRuntime);
                close(reduceRuntime);
                Misc.free(dispatcher);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(messageBus);
            }
        });
    }

    private void assertUnorderedOwnerReleasesCarrier(boolean hasDispatcher) throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, TimeUnit.HOURS.toMillis(1));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE unordered_slot AS (SELECT x FROM long_sequence(1))");
            final MessageBusImpl messageBus = new MessageBusImpl(new CairoConfigurationWrapper(configuration) {
                @Override
                public int getUnorderedPageFrameReduceQueueCapacity() {
                    return 1;
                }
            });
            final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
            final FiberRuntime ownerRuntime = new FiberRuntime(1);
            final PageFrameReduceDispatcher dispatcher = hasDispatcher
                    ? new PageFrameReduceDispatcher(engine, messageBus, dispatcherRuntime)
                    : null;
            messageBus.setPageFrameReduceDispatcher(dispatcher);
            final RingQueue<UnorderedPageFrameReduceTask> queue = messageBus.getUnorderedPageFrameReduceQueue();
            final MPSequence pubSeq = messageBus.getUnorderedPageFrameReducePubSeq();
            final MCSequence subSeq = messageBus.getUnorderedPageFrameReduceSubSeq();
            final UnorderedPageFrameSequence<StatefulAtom> ownerSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            );
            final UnorderedPageFrameSequence<StatefulAtom> foreignSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _, _) -> {
                    },
                    1
            );
            final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    ownerFailure.set(th);
                }

                @Override
                protected boolean runStep() {
                    ownerSequence.dispatchAndAwait();
                    return true;
                }
            };
            try (
                    RecordCursorFactory ownerFactory = select("SELECT * FROM unordered_slot");
                    RecordCursorFactory foreignFactory = select("SELECT * FROM unordered_slot")
            ) {
                ownerSequence.of(ownerFactory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                ownerSequence.prepareForDispatch();
                foreignSequence.of(foreignFactory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                foreignSequence.prepareForDispatch();
                Assert.assertEquals(1, queue.getCycle());
                final long heldCursor = pubSeq.next();
                Assert.assertTrue(heldCursor > -1);
                queue.get(heldCursor).of(foreignSequence, 0);
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerRuntime.launch(ownerTask));
                    final Thread carrier = new Thread(() -> ownerRuntime.drain(1), "owner-carrier");
                    carrier.start();
                    carrier.join(5_000);
                    final boolean isCarrierReleased = !carrier.isAlive();
                    pubSeq.done(heldCursor);
                    carrier.join();
                    Assert.assertTrue("owner held the only carrier while the unordered queue was full", isCarrierReleased);
                    Assert.assertFalse(ownerTask.isDone());
                    Assert.assertEquals(hasDispatcher ? 1 : 0, ownerRuntime.getParkedFiberCount());
                    Assert.assertEquals(0, ownerSequence.getDoneLatch().getCount());

                    if (hasDispatcher) {
                        Assert.assertFalse(dispatcher.consumeUnordered(-1, queue, subSeq, null));
                    }
                    Assert.assertEquals(1, ownerRuntime.drain(1));
                    Assert.assertTrue(ownerTask.isDone());
                    Assert.assertNull(ownerFailure.get());
                    Assert.assertEquals(-1, ownerSequence.getDoneLatch().getCount());
                    dispatcherRuntime.drain(8);
                    Assert.assertEquals(-1, foreignSequence.getDoneLatch().getCount());
                } finally {
                    if (dispatcher != null && !ownerTask.isDone()) {
                        dispatcher.beginQuiesce();
                        ownerRuntime.drain(8);
                    }
                }
            } finally {
                close(dispatcherRuntime);
                close(ownerRuntime);
                Misc.free(dispatcher);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(messageBus);
            }
        });
    }

    private void assertUnorderedStolenFrameMode(boolean isLimited, boolean isForeign, boolean isFiberModeExpected) throws Exception {
        assertMemoryLeak(() -> {
            final RecordingFiberDispatchController controller = new RecordingFiberDispatchController();
            final FiberRuntime runtime = controller.createRuntime(1);
            final RingQueue<UnorderedPageFrameReduceTask> queue = new RingQueue<>(UnorderedPageFrameReduceTask::new, 1);
            final MPSequence pubSeq = new MPSequence(queue.getCycle());
            final MCSequence subSeq = new MCSequence(queue.getCycle());
            pubSeq.then(subSeq).then(pubSeq);
            final AtomicReference<Boolean> fiberMode = new AtomicReference<>();
            final UnorderedPageFrameSequence<StatefulAtom> ownerSequence = newUnorderedStealSequence(fiberMode);
            final UnorderedPageFrameSequence<StatefulAtom> foreignSequence = newUnorderedStealSequence(fiberMode);
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final FiberTask ownerTask = new FiberTask() {
                @Override
                protected void onError(Throwable th) {
                    failure.set(th);
                }

                @Override
                protected boolean runStep() {
                    Assert.assertFalse(UnorderedPageFrameReduceJob.consumeQueue(queue, subSeq, record, circuitBreaker, ownerSequence));
                    return true;
                }
            };
            try {
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor > -1);
                queue.get(cursor).of(isForeign ? foreignSequence : ownerSequence, 0);
                pubSeq.done(cursor);
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(ownerTask, limitedContext(isLimited)));
                Assert.assertEquals(1, runtime.drain(1));
                Assert.assertTrue(ownerTask.isDone());
                Assert.assertNull(failure.get());
                Assert.assertEquals(isFiberModeExpected, fiberMode.get());
            } finally {
                close(runtime);
                Misc.free(circuitBreaker);
                Misc.free(record);
                Misc.free(foreignSequence);
                Misc.free(ownerSequence);
                Misc.free(queue);
            }
        });
    }

    private void assertUnorderedTailCompletion(TailCompletionScenario scenario) throws Exception {
        assertMemoryLeak(() -> {
            final boolean hasManagedOwner = switch (scenario) {
                case MANAGED_DISPATCHER_QUIESCE, MANAGED_OWNER_QUIESCE, MANAGED_POLL,
                     MANAGED_POLL_FAILURE, MANAGED_PRIMARY_CANCEL, MANAGED_SUPPLEMENTAL_CANCEL,
                     MANAGED_TIMER_SHUTDOWN -> true;
                default -> false;
            };
            final boolean isHealthyCompletion = scenario == TailCompletionScenario.HEALTHY_REUSE
                    || scenario == TailCompletionScenario.MANAGED_POLL;
            final boolean isPollFailure = scenario == TailCompletionScenario.MANAGED_POLL_FAILURE;
            final RuntimeException pollFailure = new RuntimeException("injected managed tail poll failure");
            final TimerShards tailTimerShards = new TimerShards(1, "test-unordered-tail", LOG);
            final CairoConfiguration timerConfiguration = new CairoConfigurationWrapper(configuration) {
                @Override
                public long getQueryContinuationWakeIntervalMillis() {
                    return TimeUnit.HOURS.toMillis(1);
                }

                @Override
                public long getSqlParallelWorkStealingSpinTimeout() {
                    return 16_000;
                }
            };
            try {
                tailTimerShards.start();
                try (
                        CairoEngine testEngine = new CairoEngine(timerConfiguration) {
                            @Override
                            public TimerShards getTimerShards() {
                                return tailTimerShards;
                            }
                        };
                        SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(testEngine, 1)
                                .with(sqlExecutionContext.getSecurityContext())
                ) {
                    final String tableName = "unordered_tail_" + scenario.name();
                    testEngine.execute("CREATE TABLE " + tableName + " AS (SELECT x FROM long_sequence(1))", executionContext);
                    final FiberRuntime dispatcherRuntime = new FiberRuntime(1);
                    final RecordingFiberDispatchController controller = hasManagedOwner
                            ? new RecordingFiberDispatchController()
                            : null;
                    final FiberRuntime ownerRuntime = controller != null
                            ? controller.createRuntime(1)
                            : new FiberRuntime(1);
                    final FiberDispatchContext parallelContext = new FiberDispatchContext() {
                        @Override
                        public long getQueryRegistryOwnerId() {
                            return 2;
                        }
                    };
                    final FiberDispatchContext queryContext = new FiberDispatchContext() {
                        @Override
                        public FiberDispatchContext getParallelDispatchContext() {
                            return parallelContext;
                        }

                        @Override
                        public long getQueryRegistryOwnerId() {
                            return 1;
                        }
                    };
                    final FiberCancellationSignal primaryCancellation = new FiberCancellationSignal();
                    final FiberCancellationSignal supplementalCancellation = new FiberCancellationSignal();
                    final AtomicInteger directStealCount = new AtomicInteger();
                    final AtomicInteger ownerCompletionCount = new AtomicInteger();
                    final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
                    try (
                            SqlCompiler compiler = testEngine.getSqlCompiler();
                            RecordCursorFactory factory = compiler.compile("SELECT * FROM " + tableName, executionContext)
                                    .getRecordCursorFactory();
                            PageFrameReduceDispatcher dispatcher = new PageFrameReduceDispatcher(
                                    testEngine,
                                    testEngine.getMessageBus(),
                                    dispatcherRuntime
                            )
                    ) {
                        final WorkStealingStrategy strategy = new WorkStealingStrategy() {
                            @Override
                            public WorkStealingStrategy of(AtomicInteger startedCounter) {
                                directStealCount.set(0);
                                return this;
                            }

                            @Override
                            public void onBeforeDirectSteal() {
                                final int stealCount = directStealCount.incrementAndGet();
                                final MCSequence subSeq = testEngine.getMessageBus().getUnorderedPageFrameReduceSubSeq();
                                final long cursor = subSeq.next();
                                Assert.assertTrue("the last frame must still be queued", cursor > -1);
                                final UnorderedPageFrameReduceTask task = testEngine.getMessageBus()
                                        .getUnorderedPageFrameReduceQueue().get(cursor);
                                final UnorderedPageFrameSequence<?> taskSequence = task.getFrameSequence();
                                task.clear();
                                subSeq.done(cursor);
                                try {
                                    Assert.assertEquals(1, stealCount);
                                    Assert.assertEquals(0, taskSequence.getDoneLatch().getCount());
                                    // The owner passed its loop-top completion and circuit-breaker checks.
                                    // Model a helper finishing before the owner's empty queue poll returns.
                                    switch (scenario) {
                                        case DISPATCHER_QUIESCE -> dispatcher.beginQuiesce();
                                        case HEALTHY_REUSE -> {
                                        }
                                        case MANAGED_DISPATCHER_QUIESCE -> dispatcher.beginQuiesce();
                                        case MANAGED_OWNER_QUIESCE -> ownerRuntime.beginQuiesce();
                                        case MANAGED_POLL, MANAGED_POLL_FAILURE -> {
                                        }
                                        case MANAGED_PRIMARY_CANCEL -> primaryCancellation.cancel();
                                        case MANAGED_SUPPLEMENTAL_CANCEL -> supplementalCancellation.cancel();
                                        case MANAGED_TIMER_SHUTDOWN -> tailTimerShards.shutdown();
                                        case OWNER_QUIESCE -> ownerRuntime.beginQuiesce();
                                        case PRIMARY_CANCEL -> primaryCancellation.cancel();
                                        case SUPPLEMENTAL_CANCEL -> supplementalCancellation.cancel();
                                        case TIMER_SHUTDOWN -> tailTimerShards.shutdown();
                                    }
                                } finally {
                                    // Hold back progress publication: cancellation must win at registration.
                                    taskSequence.getDoneLatch().countDown();
                                }
                            }

                            @Override
                            public boolean shouldSteal(int finishedCount) {
                                return true;
                            }
                        };
                        final FactoryProvider strategyProvider = new DefaultFactoryProvider() {
                            @Override
                            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                                    @NotNull CairoConfiguration configuration,
                                    int workerCount,
                                    @NotNull StatefulAtom atom
                            ) {
                                return strategy;
                            }
                        };
                        final CairoConfiguration sequenceConfiguration = new CairoConfigurationWrapper(timerConfiguration) {
                            @Override
                            public @NotNull FactoryProvider getFactoryProvider() {
                                return strategyProvider;
                            }
                        };
                        testEngine.getMessageBus().setPageFrameReduceDispatcher(dispatcher);
                        try (UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                                testEngine,
                                sequenceConfiguration,
                                testEngine.getMessageBus(),
                                new StatefulAtom() {
                                },
                                (_, _, _, _, _, _) -> Assert.fail("the helper already claimed the last frame"),
                                1
                        ) {
                            @Override
                            public FiberDispatchContext getDispatchContext() {
                                return hasManagedOwner ? parallelContext : super.getDispatchContext();
                            }
                        }) {
                            if (controller != null) {
                                controller.setCooperativePollAction(() -> {
                                    final Fiber currentFiber = Objects.requireNonNull(Fiber.current());
                                    Assert.assertSame(queryContext, Fiber.getDispatchContext());
                                    Assert.assertEquals(0, currentFiber.getWaitCoordinator().currentToken());
                                    Assert.assertFalse(currentFiber.getWaitCoordinator().hasInFlightRegistrations());
                                    if (isPollFailure) {
                                        throw pollFailure;
                                    }
                                    if (scenario == TailCompletionScenario.MANAGED_POLL) {
                                        Assert.assertTrue(Fiber.yieldForDispatch());
                                    } else {
                                        Assert.fail("managed tail cancellation or shutdown reached the ticket poll");
                                    }
                                });
                            }
                            try {
                                final int runCount = scenario == TailCompletionScenario.HEALTHY_REUSE ? 2 : 1;
                                for (int i = 0; i < runCount; i++) {
                                    if (i > 0) {
                                        frameSequence.reset();
                                    }
                                    frameSequence.of(factory, executionContext, PartitionFrameCursorFactory.ORDER_ASC);
                                    frameSequence.prepareForDispatch();
                                    Assert.assertEquals(1, frameSequence.getFrameCount());
                                    if (hasManagedOwner) {
                                        Assert.assertSame(parallelContext, frameSequence.getDispatchContext());
                                    } else {
                                        Assert.assertNull(frameSequence.getDispatchContext());
                                    }
                                    final FiberTask ownerTask = new FiberTask() {
                                        @Override
                                        public FiberCancellationSignal getCancellationSignal() {
                                            return primaryCancellation;
                                        }

                                        @Override
                                        protected void onError(Throwable th) {
                                            ownerFailure.set(th);
                                        }

                                        @Override
                                        protected boolean runStep() {
                                            final FiberCancellationSignal previousSignal = SuspensionScope.getSupplementalCancellationSignal();
                                            final long previousGeneration = SuspensionScope.getSupplementalCancellationSignalGeneration();
                                            SuspensionScope.enterSupplementalCancellationSignal(
                                                    supplementalCancellation,
                                                    supplementalCancellation.getGeneration()
                                            );
                                            try {
                                                // A healthy SQL breaker must not hide cancellation in either scope slot.
                                                frameSequence.dispatchAndAwait();
                                                if (!isHealthyCompletion) {
                                                    throw new AssertionError("tail completion bypassed " + scenario);
                                                }
                                                final FiberWaitCoordinator coordinator = Objects.requireNonNull(Fiber.current()).getWaitCoordinator();
                                                Assert.assertEquals(0, coordinator.currentToken());
                                                Assert.assertFalse(coordinator.hasInFlightRegistrations());
                                                ownerCompletionCount.incrementAndGet();
                                                return true;
                                            } finally {
                                                SuspensionScope.enterSupplementalCancellationSignal(previousSignal, previousGeneration);
                                            }
                                        }
                                    };
                                    Assert.assertSame(
                                            LaunchResult.LAUNCHED,
                                            ownerRuntime.launch(ownerTask, hasManagedOwner ? queryContext : null)
                                    );
                                    Assert.assertEquals(1, ownerRuntime.drain(1));
                                    if (scenario == TailCompletionScenario.MANAGED_POLL) {
                                        Assert.assertFalse("the dispatch yield must end the first mount", ownerTask.isDone());
                                        Assert.assertEquals(1, ownerRuntime.drain(1));
                                    }
                                    Assert.assertTrue(ownerTask.isDone());
                                    if (isHealthyCompletion) {
                                        Assert.assertNull(ownerFailure.get());
                                        Assert.assertTrue(frameSequence.isActive());
                                        Assert.assertEquals(i + 1, ownerCompletionCount.get());
                                        Assert.assertEquals(1, ownerRuntime.getCreatedFiberCount());
                                        Assert.assertEquals(1, ownerRuntime.getLiveFiberCount());
                                        Assert.assertEquals(1, ownerRuntime.getRetainedFiberCount());
                                        Assert.assertEquals(0, ownerRuntime.getMountedCount());
                                        Assert.assertEquals(0, ownerRuntime.getQueuedCount());
                                        Assert.assertEquals(0, dispatcherRuntime.getLiveFiberCount());
                                        Assert.assertTrue(tailTimerShards.isRunning());
                                    } else if (isPollFailure) {
                                        Assert.assertSame(pollFailure, ownerFailure.get());
                                        Assert.assertTrue(frameSequence.isActive());
                                    } else {
                                        Assert.assertTrue("expected query cancellation for " + scenario, ownerFailure.get() instanceof CairoException);
                                        final CairoException exception = (CairoException) ownerFailure.get();
                                        Assert.assertTrue(exception.isCancellation());
                                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, exception.getInterruptionReason());
                                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, frameSequence.getCancelReason());
                                    }
                                    Assert.assertEquals(1, directStealCount.get());
                                    Assert.assertEquals(-1, frameSequence.getDoneLatch().getCount());
                                    Assert.assertEquals(0, ownerRuntime.getOutstandingTaskCount());
                                    Assert.assertEquals(0, ownerRuntime.getParkedFiberCount());
                                    Assert.assertEquals(0, dispatcher.getCreatedTaskCount());
                                    Assert.assertEquals(0, tailTimerShards.size());
                                    if (controller != null) {
                                        final int expectedPollCount = scenario == TailCompletionScenario.MANAGED_POLL
                                                || isPollFailure ? 1 : 0;
                                        Assert.assertEquals(expectedPollCount, controller.getCooperativePollCount());
                                        if (expectedPollCount > 0) {
                                            Assert.assertSame(queryContext, controller.getPolledContext(0));
                                            Assert.assertEquals(1, controller.getPolledOwnerId(0));
                                        }
                                        final int expectedMountCount = scenario == TailCompletionScenario.MANAGED_POLL ? 2 : 1;
                                        Assert.assertEquals(expectedMountCount, controller.getMountCount());
                                        Assert.assertEquals(expectedMountCount, controller.getUnmountCount());
                                        for (int mount = 0; mount < expectedMountCount; mount++) {
                                            Assert.assertSame(queryContext, controller.getMountedContext(mount));
                                            Assert.assertEquals(1, controller.getMountedOwnerId(mount));
                                        }
                                    }
                                    primaryCancellation.reset();
                                    supplementalCancellation.reset();
                                }
                            } finally {
                                // Drain abandoned publications before closing a possibly parked owner.
                                try {
                                    close(dispatcherRuntime);
                                } finally {
                                    close(ownerRuntime);
                                }
                            }
                        }
                    }
                }
            } finally {
                tailTimerShards.shutdown();
            }
        });
    }

    // An owner that may not publish reduces every task locally. On its fiber the reduce scope hands it the sequence's
    // circuit breaker; on a plain thread, where no read parks, the reduce leaves the thread's own source alone.
    private void assertOwnerReducesLocally(boolean isOnFiber) throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE local_reduce AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final FiberRuntime runtime = new FiberRuntime(1);
            final CancellationBinding.Source connectionSource = newConnectionSource();
            final ObjList<CancellationBinding.Source> reducerSources = new ObjList<>();
            final AtomicReference<CancellationBinding.Source> restoredSource = new AtomicReference<>();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> reducerSources.add(SuspensionScope.getCancellationSource()),
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    1,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final Runnable owner = () -> {
                SuspensionScope.enterCancellationSource(connectionSource);
                for (int i = 0, n = sequence.getTaskCount(); i < n; i++) {
                    final long cursor = sequence.next();
                    Assert.assertEquals(i, cursor);
                    sequence.collect(cursor, false);
                }
                restoredSource.set(SuspensionScope.getCancellationSource());
            };
            try (RecordCursorFactory factory = select("local_reduce")) {
                sequence.of(factory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                sequence.prepareForDispatch();
                Assert.assertEquals(2, sequence.getTaskCount());
                sequence.setPublicationRefusedForTesting(true);
                runOwner(runtime, owner, isOnFiber, failure);
                Assert.assertEquals(2, sequence.getLocalReduceCount());
                final CancellationBinding.Source expectedSource =
                        isOnFiber ? sequence.getCircuitBreaker() : connectionSource;
                Assert.assertNotNull(expectedSource);
                Assert.assertEquals(2, reducerSources.size());
                Assert.assertSame(expectedSource, reducerSources.getQuick(0));
                Assert.assertSame(expectedSource, reducerSources.getQuick(1));
                Assert.assertSame(connectionSource, restoredSource.get());
                sequence.await();
            } finally {
                SuspensionScope.enterCancellationSource(null);
                close(runtime);
                Misc.free(sequence);
            }
        });
    }

    // Frame 1 finds the one-slot queue full and the strategy holding the owner back, so the owner reduces it locally;
    // then it steals frame 0 back from the queue. On its fiber both reduces carry the sequence's circuit breaker; on a
    // plain thread they leave the thread's own source alone.
    private void assertUnorderedOwnerReducesLocally(boolean isOnFiber) throws Exception {
        setProperty(PropertyKey.CAIRO_UNORDERED_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 1);
        final WorkStealingStrategy noStealStrategy = new WorkStealingStrategy() {
            @Override
            public WorkStealingStrategy of(AtomicInteger startedCounter) {
                return this;
            }

            @Override
            public boolean shouldSteal(int finishedCount) {
                return false;
            }
        };
        final FactoryProvider noStealProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                return noStealStrategy;
            }
        };
        final CairoConfiguration noStealConfiguration = new CairoConfigurationWrapper(configuration) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return noStealProvider;
            }
        };
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, sqlExecutionContext) -> {
            execute(compiler, """
                    CREATE TABLE unordered_local_reduce AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, sqlExecutionContext);
            Assert.assertNull(engine.getMessageBus().getPageFrameReduceDispatcher());
            final FiberRuntime runtime = new FiberRuntime(1);
            final CancellationBinding.Source connectionSource = newConnectionSource();
            final IntList reducedFrames = new IntList();
            final ObjList<CancellationBinding.Source> reducerSources = new ObjList<>();
            final AtomicReference<CancellationBinding.Source> restoredSource = new AtomicReference<>();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final UnorderedPageFrameSequence<StatefulAtom> frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    noStealConfiguration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, frameIndex, _, _, _) -> {
                        reducedFrames.add(frameIndex);
                        reducerSources.add(SuspensionScope.getCancellationSource());
                    },
                    1
            );
            final Runnable owner = () -> {
                SuspensionScope.enterCancellationSource(connectionSource);
                frameSequence.dispatchAndAwait();
                restoredSource.set(SuspensionScope.getCancellationSource());
            };
            try (
                    RecordCursorFactory factory = compiler.compile("unordered_local_reduce", sqlExecutionContext)
                            .getRecordCursorFactory()
            ) {
                frameSequence.of(factory, sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                frameSequence.prepareForDispatch();
                Assert.assertEquals(2, frameSequence.getFrameCount());
                runOwner(runtime, owner, isOnFiber, failure);
                Assert.assertEquals("[1,0]", reducedFrames.toString());
                final CancellationBinding.Source expectedSource =
                        isOnFiber ? frameSequence.getCircuitBreaker() : connectionSource;
                Assert.assertNotNull(expectedSource);
                Assert.assertEquals(2, reducerSources.size());
                Assert.assertSame(expectedSource, reducerSources.getQuick(0));
                Assert.assertSame(expectedSource, reducerSources.getQuick(1));
                Assert.assertSame(connectionSource, restoredSource.get());
            } finally {
                SuspensionScope.enterCancellationSource(null);
                close(runtime);
                Misc.free(frameSequence);
            }
        }, configuration, LOG));
    }

    private PageFrameSequence<StatefulAtom> newScopeProbeSequence(
            PageFrameReducer reducer,
            SqlExecutionCircuitBreaker circuitBreaker,
            boolean isUninterruptible
    ) {
        return new SyntheticPageFrameSequence<>(
                engine,
                configuration,
                engine.getMessageBus(),
                new StatefulAtom() {
                },
                reducer,
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                1,
                PageFrameReduceTask.TYPE_FILTER
        ) {
            @Override
            public SqlExecutionCircuitBreaker getCircuitBreaker() {
                return circuitBreaker;
            }

            @Override
            public boolean isUninterruptible() {
                return isUninterruptible;
            }
        };
    }

    private UnorderedPageFrameSequence<StatefulAtom> newUnorderedScopeProbeSequence(
            UnorderedPageFrameReducer reducer,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        return new UnorderedPageFrameSequence<>(
                engine,
                configuration,
                engine.getMessageBus(),
                new StatefulAtom() {
                },
                reducer,
                1
        ) {
            @Override
            public SqlExecutionCircuitBreaker getCircuitBreaker() {
                return circuitBreaker;
            }
        };
    }

    @FunctionalInterface
    private interface BlockedOwnerSetup {
        FiberTask start(
                PageFrameReduceDispatcher dispatcher,
                FiberRuntime ownerRuntime,
                FiberRuntime queryRuntime,
                PageFrameSequence<StatefulAtom> sequence,
                RingQueue<PageFrameReduceTask> queue,
                MCSequence reduceSubSeq,
                AtomicReference<Throwable> failure
        );
    }

    private enum ProgressBeforeTimerScenario {
        PRIMARY_CANCEL,
        RUNTIME_QUIESCE,
        SUPPLEMENTAL_CANCEL,
        TIMER_SHUTDOWN,
        TIMER_SHUTDOWN_DURING_REGISTRATION
    }

    private enum TailCompletionScenario {
        DISPATCHER_QUIESCE,
        HEALTHY_REUSE,
        MANAGED_DISPATCHER_QUIESCE,
        MANAGED_OWNER_QUIESCE,
        MANAGED_POLL,
        MANAGED_POLL_FAILURE,
        MANAGED_PRIMARY_CANCEL,
        MANAGED_SUPPLEMENTAL_CANCEL,
        MANAGED_TIMER_SHUTDOWN,
        OWNER_QUIESCE,
        PRIMARY_CANCEL,
        SUPPLEMENTAL_CANCEL,
        TIMER_SHUTDOWN
    }

    private static final class BlockingDoneMCSequence extends MCSequence {
        private final CountDownLatch doneEntered = new CountDownLatch(1);
        private final CountDownLatch doneRelease = new CountDownLatch(1);

        private BlockingDoneMCSequence(int cycle) {
            super(cycle);
        }

        @Override
        public void done(long cursor) {
            if (cursor == 0) {
                doneEntered.countDown();
                try {
                    if (!doneRelease.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting to release sequence completion");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
            super.done(cursor);
        }

        private boolean awaitDoneEntry() throws InterruptedException {
            return doneEntered.await(5, TimeUnit.SECONDS);
        }

        private void releaseDone() {
            doneRelease.countDown();
        }
    }

    private static final class ClaimNotifyingMCSequence extends MCSequence {
        private final CountDownLatch cursorClaimed = new CountDownLatch(1);

        private ClaimNotifyingMCSequence(int cycle) {
            super(cycle);
        }

        @Override
        public long next() {
            final long cursor = super.next();
            if (cursor > -1) {
                cursorClaimed.countDown();
            }
            return cursor;
        }

        private boolean awaitClaim() throws InterruptedException {
            return cursorClaimed.await(5, TimeUnit.SECONDS);
        }
    }

    // Grants at most limit helper permits at once, as a context whose work can wait for CPU does, and counts them. With
    // a flip source, its work turns limited or unlimited at a third of its checks, as a group's limit may mid-query.
    private static final class HelperPermitContext implements FiberDispatchContext {
        private final AtomicInteger acquireCount = new AtomicInteger();
        private final @Nullable Rnd flipRnd;
        private final AtomicInteger grantedCount = new AtomicInteger();
        private final AtomicInteger heldCount = new AtomicInteger();
        private volatile boolean isParallelWorkLimited;
        private final int limit;
        private final AtomicInteger overReleaseCount = new AtomicInteger();

        private HelperPermitContext(int limit, boolean isParallelWorkLimited) {
            this(limit, isParallelWorkLimited, null);
        }

        private HelperPermitContext(int limit, boolean isParallelWorkLimited, @Nullable Rnd flipRnd) {
            this.flipRnd = flipRnd;
            this.isParallelWorkLimited = isParallelWorkLimited;
            this.limit = limit;
        }

        @Override
        public boolean isParallelWorkLimited() {
            final Rnd rnd = flipRnd;
            if (rnd == null) {
                return isParallelWorkLimited;
            }
            synchronized (rnd) {
                if (rnd.nextInt(3) == 0) {
                    isParallelWorkLimited = !isParallelWorkLimited;
                }
                return isParallelWorkLimited;
            }
        }

        @Override
        public void releaseHelperPermit() {
            if (heldCount.decrementAndGet() < 0) {
                overReleaseCount.incrementAndGet();
            }
        }

        @Override
        public boolean tryAcquireHelperPermit() {
            acquireCount.incrementAndGet();
            while (true) {
                final int held = heldCount.get();
                if (held >= limit) {
                    return false;
                }
                if (heldCount.compareAndSet(held, held + 1)) {
                    grantedCount.incrementAndGet();
                    return true;
                }
            }
        }

        private void assertPublished(String sql, long publishedCount) {
            if (flipRnd != null) {
                return;
            }
            if (!isParallelWorkLimited) {
                Assert.assertEquals(sql, 0, acquireCount.get());
                Assert.assertTrue(sql, publishedCount > 0);
            } else if (limit == 0) {
                Assert.assertEquals(sql, 0, publishedCount);
            } else {
                Assert.assertTrue(sql, grantedCount.get() > 0);
                Assert.assertTrue(sql, publishedCount <= grantedCount.get());
            }
        }
    }

    private static class OneShotTask extends FiberTask {
        @Override
        protected boolean runStep() {
            return true;
        }
    }

    // Dispatcher-only fixtures publish one-frame tasks without opening a page-frame cursor.
    private static class SyntheticPageFrameSequence<T extends StatefulAtom> extends PageFrameSequence<T> {
        private SyntheticPageFrameSequence(
                CairoEngine engine,
                CairoConfiguration configuration,
                MessageBus messageBus,
                T atom,
                PageFrameReducer reducer,
                PageFrameReduceTaskFactory localTaskFactory,
                int sharedQueryWorkerCount,
                byte taskType
        ) {
            super(engine, configuration, messageBus, atom, reducer, localTaskFactory, sharedQueryWorkerCount, taskType);
        }

        @Override
        public int getTaskFirstFrame(int taskIndex) {
            return taskIndex;
        }

        @Override
        public int getTaskFrameCount(int taskIndex) {
            return 1;
        }
    }
}
