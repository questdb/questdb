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

package io.questdb.test.cutlass.qwp;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cutlass.http.ActiveConnectionTracker;
import io.questdb.cutlass.http.ConnectionAware;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.qwp.server.egress.QwpEgressProcessorState;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.metrics.LongGauge;
import io.questdb.metrics.LongGaugeImpl;
import io.questdb.network.DefaultIODispatcherConfiguration;
import io.questdb.network.IOContextFactoryImpl;
import io.questdb.network.IODispatcher;
import io.questdb.network.IODispatchers;
import io.questdb.network.PlainSocketFactory;
import io.questdb.std.AssociativeCache;
import io.questdb.std.ConcurrentAssociativeCache;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.WeakMutableObjectPool;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;

public class QwpEgressResourceLifecycleTest extends AbstractTest {

    @Test
    public void testDisconnectFailureRestartsListenerAtConnectionLimit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final var configuration = new DefaultTestCairoConfiguration(root);
            final var http = new DefaultHttpServerConfiguration(configuration);
            final var gauge = new LongGaugeImpl("connections");
            final var failure = new IllegalStateException("QWP cursor close");
            final var dispatcherConfig = new DefaultIODispatcherConfiguration() {
                @Override
                public int getBindPort() {
                    return 0;
                }

                @Override
                public LongGauge getConnectionCountGauge() {
                    return gauge;
                }

                @Override
                public int getLimit() {
                    return 1;
                }
            };
            final var factory = new IOContextFactoryImpl<>(() -> new HttpConnectionContext(http, PlainSocketFactory.INSTANCE), 1);
            try (
                    factory;
                    var dispatcher = IODispatchers.create(dispatcherConfig, factory);
                    var first = new Socket("127.0.0.1", dispatcher.getPort())
            ) {
                final var checkedOut = new AtomicReference<HttpConnectionContext>();
                first.getOutputStream().write(1);
                TestUtils.assertEventually(() -> {
                    dispatcher.run();
                    dispatcher.processIOQueue((operation, context, d) -> {
                        checkedOut.set(context);
                        return true;
                    });
                    Assert.assertNotNull(checkedOut.get());
                });
                Assert.assertFalse(dispatcher.isListening());
                Assert.assertEquals(1, gauge.getValue());

                final var state = new QwpEgressProcessorState(configuration);
                new LocalValue<QwpEgressProcessorState>().set(checkedOut.get(), state);
                state.beginStreaming(1, null, new TrackingRecordCursor(new ArrayList<>()) {
                    @Override
                    public void close() {
                        throw failure;
                    }
                }, 0, 0, "select 1", CompiledQuery.SELECT, false);
                dispatcher.disconnect(checkedOut.get(), IODispatcher.DISCONNECT_REASON_TEST);
                dispatcher.disconnect(checkedOut.get(), IODispatcher.DISCONNECT_REASON_TEST);

                Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, dispatcher::run));
                dispatcher.run();
                Assert.assertEquals(0, dispatcher.getConnectionCount());
                Assert.assertEquals(0, gauge.getValue());
                Assert.assertTrue(dispatcher.isListening());

                try (var second = new Socket("127.0.0.1", dispatcher.getPort())) {
                    second.getOutputStream().write(2);
                    TestUtils.assertEventually(() -> {
                        dispatcher.run();
                        Assert.assertEquals(1, dispatcher.getConnectionCount());
                    });
                    Assert.assertEquals(1, gauge.getValue());
                }
            } finally {
                factory.freeThreadLocal();
            }
        });
    }

    @Test
    public void testEndWhileParkedDoesNotRemountOwner() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                state.beginSqlExecutionOwner("SELECT 1", executionContext, CompiledQuery.SELECT);
                state.beginStreaming(
                        1,
                        null,
                        new TrackingRecordCursor(engine.events),
                        0,
                        0,
                        "SELECT 1",
                        CompiledQuery.SELECT,
                        false
                );
                state.parkSqlExecutionOwner();

                state.endStreaming();

                Assert.assertEquals(
                        List.of(
                                "owner.begin",
                                "cursor.suspend",
                                "owner.unmount",
                                "cursor.close",
                                "owner.end"
                        ),
                        engine.events
                );
            }
        });
    }

    @Test
    public void testHttpClearFinishesAfterCursorThrows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final var configuration = new DefaultTestCairoConfiguration(root);
            final var http = new DefaultHttpServerConfiguration(configuration);
            final var failure = new IllegalStateException("cursor");
            final AtomicInteger siblingsDisconnected = new AtomicInteger();
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    var pool = new WeakMutableObjectPool<>(() -> new HttpConnectionContext(http, PlainSocketFactory.INSTANCE), 1);
                    var context = pool.pop()
            ) {
                final long scratchBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                final var state = new QwpEgressProcessorState(configuration);
                final var key = new LocalValue<QwpEgressProcessorState>();
                key.set(context, state);
                state.zstdCompressScratch(65536);
                for (int i = 0; i < 32; i++) {
                    new LocalValue<ConnectionAware>().set(context, siblingsDisconnected::incrementAndGet);
                }
                final var breaker = context.getOrCreateCircuitBreaker(engine);
                breaker.of(42);
                breaker.resetTimer();
                context.switchProtocol();
                state.getConnSymbolDict().addEntry("old connection");
                state.beginStreaming(1, null, new TrackingRecordCursor(engine.events) {
                    @Override
                    public void close() {
                        throw failure;
                    }
                }, 0, 0, "select 1", CompiledQuery.SELECT, false);

                Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, () -> pool.push(context)));
                Assert.assertEquals(0, pool.size());
                Assert.assertNull(key.get(context));
                Assert.assertEquals(scratchBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
                Assert.assertEquals(0, state.getConnSymbolDict().size());
                Assert.assertEquals(32, siblingsDisconnected.get());
                Assert.assertEquals(-1, breaker.getFd());
                Assert.assertFalse(breaker.isTimerSet());
            }
        });
    }

    @Test
    public void testHttpCloseFinishesAfterCursorAndFactoryThrow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final var configuration = new DefaultTestCairoConfiguration(root);
            final var http = new DefaultHttpServerConfiguration(configuration);
            final var cursorFailure = new IllegalStateException("cursor");
            final var factoryFailure = new IllegalStateException("factory");
            final AtomicInteger siblingsClosed = new AtomicInteger();
            final long nativeBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            final long httpBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_HTTP_CONN);
            try (var context = new HttpConnectionContext(http, PlainSocketFactory.INSTANCE)) {
                final var state = new QwpEgressProcessorState(configuration);
                final LocalValue<QwpEgressProcessorState> key = new LocalValue<>();
                key.set(context, state);
                for (int i = 0; i < 32; i++) {
                    new LocalValue<QuietCloseable>().set(context, siblingsClosed::incrementAndGet);
                }
                state.zstdCompressScratch(65536);
                state.getConnSymbolDict().addEntry("old connection");
                state.beginStreaming(1, new TrackingRecordCursorFactory() {
                    @Override
                    public void close() {
                        throw factoryFailure;
                    }
                }, new TrackingRecordCursor(new ArrayList<>()) {
                    @Override
                    public void close() {
                        throw cursorFailure;
                    }
                }, 0, 0, "select 1", CompiledQuery.SELECT, false);

                Assert.assertSame(cursorFailure, Assert.assertThrows(IllegalStateException.class, context::close));
                Assert.assertArrayEquals(new Throwable[]{factoryFailure}, cursorFailure.getSuppressed());
                Assert.assertNull(key.get(context));
                Assert.assertEquals(32, siblingsClosed.get());
                Assert.assertEquals(0, state.getConnSymbolDict().size());
                Assert.assertEquals(nativeBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
                Assert.assertEquals(httpBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_HTTP_CONN));
            }
            Assert.assertEquals(32, siblingsClosed.get());
        });
    }

    @Test
    public void testEndWithoutCacheFreesCacheableFactory() throws Exception {
        // Error, cancel and disconnect paths end streaming without a cache. A cacheable SELECT
        // factory must be freed then, not kept for a cache: the processor that started the
        // query may already be closed, and so may its cache.
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                final TrackingRecordCursorFactory factory = new TrackingRecordCursorFactory();
                state.beginSqlExecutionOwner("SELECT 1", executionContext, CompiledQuery.SELECT);
                state.beginStreaming(
                        1,
                        factory,
                        new TrackingRecordCursor(engine.events),
                        0,
                        0,
                        "SELECT 1",
                        CompiledQuery.SELECT,
                        true
                );
                Assert.assertTrue(state.isStreamingFactoryCacheable());

                state.endStreaming();
                Assert.assertEquals(List.of("owner.begin", "cursor.close", "owner.end"), engine.events);
                Assert.assertTrue(factory.closed);
                Assert.assertFalse(state.isStreamingActive());
            }
        });
    }

    @Test
    public void testOwnerEndFailureFreesFactoryInsteadOfCachingIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                final TrackingSelectCache cache = new TrackingSelectCache(engine.events);
                try (cache) {
                    final TrackingRecordCursorFactory factory = new TrackingRecordCursorFactory();
                    engine.isEndFailing = true;
                    state.beginSqlExecutionOwner("SELECT 1", executionContext, CompiledQuery.SELECT);
                    state.beginStreaming(
                            1,
                            factory,
                            new TrackingRecordCursor(engine.events),
                            0,
                            0,
                            "SELECT 1",
                            CompiledQuery.SELECT,
                            true
                    );
                    try {
                        state.endStreaming(cache);
                        Assert.fail("owner end failure was expected");
                    } catch (RuntimeException e) {
                        Assert.assertEquals("owner end failed", e.getMessage());
                    }
                    Assert.assertEquals(List.of("owner.begin", "cursor.close", "owner.end"), engine.events);
                    Assert.assertNull(cache.factory);
                    Assert.assertTrue(factory.closed);
                }
            }
        });
    }

    @Test
    public void testOwnerEndsBeforeFactoryIsCached() throws Exception {
        // Ending the owner releases the execution's resources, which include state of the
        // factory's functions. Another connection can take the factory from the shared select
        // cache as soon as it is there, so the owner has to end first.
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                final TrackingSelectCache cache = new TrackingSelectCache(engine.events);
                try (cache) {
                    final TrackingRecordCursorFactory factory = new TrackingRecordCursorFactory();
                    state.beginSqlExecutionOwner("SELECT 1", executionContext, CompiledQuery.SELECT);
                    state.beginStreaming(
                            1,
                            factory,
                            new TrackingRecordCursor(engine.events),
                            0,
                            0,
                            "SELECT 1",
                            CompiledQuery.SELECT,
                            true
                    );
                    Assert.assertEquals(List.of("owner.begin"), engine.events);

                    state.endStreaming(cache);
                    Assert.assertEquals(
                            List.of("owner.begin", "cursor.close", "owner.end", "cache.put"),
                            engine.events
                    );
                    Assert.assertSame(factory, cache.factory);
                    Assert.assertEquals("SELECT 1", cache.key);
                    Assert.assertFalse(factory.closed);
                }
            }
        });
    }

    @Test
    public void testParkResumeAndEndOrder() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                state.beginSqlExecutionOwner("SELECT 1", executionContext, CompiledQuery.SELECT);
                state.beginStreaming(
                        1,
                        null,
                        new TrackingRecordCursor(engine.events),
                        0,
                        0,
                        "SELECT 1",
                        CompiledQuery.SELECT,
                        false
                );

                state.parkSqlExecutionOwner();
                Assert.assertEquals(
                        List.of("owner.begin", "cursor.suspend", "owner.unmount"),
                        engine.events
                );

                state.resumeSqlExecutionOwner();
                Assert.assertEquals(
                        List.of(
                                "owner.begin",
                                "cursor.suspend",
                                "owner.unmount",
                                "cursor.resume",
                                "owner.mount"
                        ),
                        engine.events
                );

                state.endStreaming();
                Assert.assertEquals(
                        List.of(
                                "owner.begin",
                                "cursor.suspend",
                                "owner.unmount",
                                "cursor.resume",
                                "owner.mount",
                                "cursor.close",
                                "owner.end"
                        ),
                        engine.events
                );
            }
        });
    }

    @Test
    public void testPseudoSelectFactoryIsNotCached() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                final TrackingSelectCache cache = new TrackingSelectCache(engine.events);
                try (cache) {
                    final String sql = "COPY tab TO 'tab.csv'";
                    final TrackingRecordCursorFactory factory = new TrackingRecordCursorFactory();
                    state.beginStreaming(
                            1,
                            factory,
                            null,
                            0,
                            0,
                            sql,
                            CompiledQuery.PSEUDO_SELECT,
                            true
                    );

                    Assert.assertFalse(state.isStreamingFactoryCacheable());
                    state.endStreaming(cache);
                    Assert.assertNull(cache.factory);
                    Assert.assertFalse(engine.events.contains("cache.put"));
                    Assert.assertTrue(factory.closed);
                }
            }
        });
    }

    @Test
    public void testSelectFactoryIsCachedAfterParkedCursorCloses() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            final var http = new DefaultHttpServerConfiguration(configuration);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration);
                    ConcurrentAssociativeCache<RecordCursorFactory> cache = new ConcurrentAssociativeCache<>(http.getConcurrentCacheConfiguration());
                    HttpConnectionContext context = new HttpConnectionContext(
                            http, PlainSocketFactory.INSTANCE, cache, ActiveConnectionTracker.NO_TRACKING
                    );
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                state.setSelectCache(context.getSelectCache());
                final String sql = "SELECT 1";
                final TrackingRecordCursorFactory factory = new TrackingRecordCursorFactory();
                final CountDownLatch closing = new CountDownLatch(1);
                final CountDownLatch finishClose = new CountDownLatch(1);
                final TrackingRecordCursor cursor = new TrackingRecordCursor(engine.events) {
                    @Override
                    public void close() {
                        closing.countDown();
                        try {
                            Assert.assertTrue(finishClose.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                        super.close();
                    }
                };
                state.beginStreaming(1, factory, cursor, 0, 1, sql, CompiledQuery.SELECT, true);
                state.parkSqlExecutionOwner();
                final FutureTask<Void> finish = new FutureTask<>(() -> {
                    state.completeStreaming();
                    return null;
                });
                Thread.ofPlatform().start(finish);
                try {
                    Assert.assertTrue(closing.await(10, TimeUnit.SECONDS));
                    Assert.assertNull(cache.poll(sql));
                } finally {
                    finishClose.countDown();
                    finish.get(10, TimeUnit.SECONDS);
                }
                final RecordCursorFactory cachedFactory = context.getSelectCache().poll(sql);
                Assert.assertSame(factory, cachedFactory);
                Assert.assertFalse(factory.closed);
                Misc.free(cachedFactory);
                Assert.assertTrue(factory.closed);
            }
        });
    }

    @Test
    public void testUnmanagedScopeStillEnds() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (
                    TrackingCairoEngine engine = new TrackingCairoEngine(configuration, -1);
                    SqlExecutionContextImpl executionContext = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)
            ) {
                state.beginSqlExecutionOwner("SET x = 1", executionContext, CompiledQuery.SET);
                state.endSqlExecutionOwner();

                Assert.assertEquals(List.of("owner.begin", "owner.end"), engine.events);
                Assert.assertEquals(-1, engine.endedOwnerId);
            }
        });
    }

    private static final class TrackingCairoEngine extends CairoEngine {
        private final List<String> events = new ArrayList<>();
        private final long ownerId;
        private long endedOwnerId = Long.MIN_VALUE;
        private boolean isEndFailing;

        private TrackingCairoEngine(DefaultTestCairoConfiguration configuration) {
            this(configuration, 19);
        }

        private TrackingCairoEngine(DefaultTestCairoConfiguration configuration, long ownerId) {
            super(configuration);
            this.ownerId = ownerId;
        }

        @Override
        public long beginSqlExecution(
                CharSequence query,
                SqlExecutionContext executionContext,
                short compiledQueryType
        ) {
            events.add("owner.begin");
            return ownerId;
        }

        @Override
        public void endSqlExecution(long ownerId, SqlExecutionContext executionContext) {
            endedOwnerId = ownerId;
            events.add("owner.end");
            if (isEndFailing) {
                throw new RuntimeException("owner end failed");
            }
        }

        @Override
        public void mountSqlExecution(long ownerId, SqlExecutionContext executionContext) {
            events.add("owner.mount");
        }

        @Override
        public void unmountSqlExecution(long ownerId, SqlExecutionContext executionContext) {
            events.add("owner.unmount");
        }
    }

    private static class TrackingRecordCursorFactory implements RecordCursorFactory {
        private boolean closed;

        @Override
        public void close() {
            closed = true;
        }

        @Override
        public RecordMetadata getMetadata() {
            return null;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }
    }

    private static class TrackingRecordCursor implements RecordCursor {
        private final List<String> events;

        private TrackingRecordCursor(List<String> events) {
            this.events = events;
        }

        @Override
        public void close() {
            events.add("cursor.close");
        }

        @Override
        public Record getRecord() {
            return null;
        }

        @Override
        public Record getRecordB() {
            return null;
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
        }

        @Override
        public void resumeTimer() {
            events.add("cursor.resume");
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public void suspendTimer() {
            events.add("cursor.suspend");
        }

        @Override
        public void toTop() {
        }
    }

    private static final class TrackingSelectCache implements AssociativeCache<RecordCursorFactory> {
        private final List<String> events;
        private RecordCursorFactory factory;
        private String key;

        private TrackingSelectCache(List<String> events) {
            this.events = events;
        }

        @Override
        public int capacity() {
            return 1;
        }

        @Override
        public void clear() {
            factory = Misc.free(factory);
            key = null;
        }

        @Override
        public void close() {
            clear();
        }

        @Override
        public void invalidate(CharSequence key, Predicate<RecordCursorFactory> matches) {
            if (factory != null && matches.test(factory)) {
                factory = Misc.free(factory);
                this.key = null;
            }
        }

        @Override
        public RecordCursorFactory poll(CharSequence key) {
            final RecordCursorFactory polled = factory;
            factory = null;
            this.key = null;
            return polled;
        }

        @Override
        public RecordCursorFactory poll(CharSequence key, Function<RecordCursorFactory, RecordCursorFactory> acquire) {
            if (factory != null && acquire != null) {
                final RecordCursorFactory lease = acquire.apply(factory);
                if (lease != null) {
                    return lease;
                }
            }
            return poll(key);
        }

        @Override
        public void put(CharSequence key, RecordCursorFactory value) {
            events.add("cache.put");
            if (factory != value) {
                Misc.free(factory);
            }
            factory = value;
            this.key = key.toString();
        }

        @Override
        public void putShared(CharSequence key, RecordCursorFactory value) {
            put(key, value);
        }
    }
}
