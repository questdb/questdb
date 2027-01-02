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

package io.questdb.test.cutlass;

import io.questdb.log.LogFactory;
import io.questdb.network.DefaultIODispatcherConfiguration;
import io.questdb.network.IOContext;
import io.questdb.network.IOContextFactory;
import io.questdb.network.IODispatcher;
import io.questdb.network.IODispatchers;
import io.questdb.network.IOOperation;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.PlainSocketFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class IODispatcherReadWakeupTest {
    @Test
    public void testAdmissionReadRaces() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicLong clock = new AtomicLong();
            try (IODispatcher<Context> dispatcher = dispatcher(clock);
                 Socket client = new Socket("127.0.0.1", dispatcher.getPort())) {
                client.getOutputStream().write(1);
                final Context ctx = next(dispatcher, IOOperation.READ);
                ctx.readByte();

                final IOContext.ReadWakeup early = ctx.beginReadWakeup();
                early.signal();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                early.signal();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                quiet(dispatcher);
                client.getOutputStream().write(2);
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                ctx.readByte();

                final IOContext.ReadWakeup socketFirst = ctx.beginReadWakeup();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                client.getOutputStream().write(3);
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                ctx.readByte();
                socketFirst.signal();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));

                final IOContext.ReadWakeup both = ctx.beginReadWakeup();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                quiet(dispatcher);
                client.getOutputStream().write(4);
                both.signal();
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                ctx.readByte();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                quiet(dispatcher);

                client.getOutputStream().write(5);
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                ctx.readByte();
                final IOContext.ReadWakeup obsolete = ctx.beginReadWakeup();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                quiet(dispatcher);
                obsolete.signal();
                obsolete.close();
                quiet(dispatcher);
                client.getOutputStream().write(6);
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                ctx.readByte();

                final IOContext.ReadWakeup current = ctx.beginReadWakeup();
                dispatcher.registerChannel(ctx, IOOperation.READ);
                quiet(dispatcher);
                obsolete.signal();
                quiet(dispatcher);
                current.signal();
                Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                current.close();
                dispatcher.registerChannel(ctx, IOOperation.READ);
            }
        });
    }

    @Test
    public void testConcurrentSocketAndAdmissionSignalPublishOneRead() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (IODispatcher<Context> dispatcher = dispatcher(new AtomicLong());
                 Socket client = new Socket("127.0.0.1", dispatcher.getPort());
                 ExecutorService sender = Executors.newSingleThreadExecutor()) {
                client.setTcpNoDelay(true);
                client.getOutputStream().write(1);
                final Context ctx = next(dispatcher, IOOperation.READ);
                ctx.readByte();
                for (int i = 0; i < 64; i++) {
                    try (IOContext.ReadWakeup wakeup = ctx.beginReadWakeup()) {
                        dispatcher.registerChannel(ctx, IOOperation.READ);
                        quiet(dispatcher);
                        final Future<?> sent = sender.submit(() -> {
                            client.getOutputStream().write(1);
                            wakeup.signal();
                            return null;
                        });
                        Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                        sent.get();
                        ctx.readByte();
                        quiet(dispatcher);
                    }
                }
                dispatcher.registerChannel(ctx, IOOperation.READ);
            }
        });
    }

    @Test
    public void testSignalDuringHeartbeat() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicLong clock = new AtomicLong();
            try (IODispatcher<Context> dispatcher = dispatcher(clock);
                 Socket client = new Socket("127.0.0.1", dispatcher.getPort())) {
                client.getOutputStream().write(1);
                final Context ctx = next(dispatcher, IOOperation.READ);
                ctx.readByte();
                try (IOContext.ReadWakeup wakeup = ctx.beginReadWakeup()) {
                    dispatcher.registerChannel(ctx, IOOperation.READ);
                    quiet(dispatcher);
                    clock.set(11);
                    Assert.assertSame(ctx, next(dispatcher, IOOperation.HEARTBEAT));
                    wakeup.signal();
                    quiet(dispatcher);
                    dispatcher.registerChannel(ctx, IOOperation.HEARTBEAT);
                    Assert.assertSame(ctx, next(dispatcher, IOOperation.READ));
                    dispatcher.registerChannel(ctx, IOOperation.READ);
                    quiet(dispatcher);
                }
            }
        });
    }

    @Test
    public void testSignalCannotWakeReusedConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final Context pooled = new Context();
            try (IODispatcher<Context> dispatcher = dispatcher(new AtomicLong(), pooled::of)) {
                final IOContext.ReadWakeup previous;
                try (Socket client = new Socket("127.0.0.1", dispatcher.getPort())) {
                    client.getOutputStream().write(1);
                    Assert.assertSame(pooled, next(dispatcher, IOOperation.READ));
                    pooled.readByte();
                    previous = pooled.beginReadWakeup();
                    dispatcher.disconnect(pooled, IODispatcher.DISCONNECT_REASON_TEST);
                    dispatcher.run();
                    Assert.assertEquals(0, dispatcher.getConnectionCount());
                }
                try (Socket client = new Socket("127.0.0.1", dispatcher.getPort())) {
                    client.getOutputStream().write(2);
                    Assert.assertSame(pooled, next(dispatcher, IOOperation.READ));
                    pooled.readByte();
                    try (IOContext.ReadWakeup current = pooled.beginReadWakeup()) {
                        dispatcher.registerChannel(pooled, IOOperation.READ);
                        quiet(dispatcher);
                        previous.signal();
                        quiet(dispatcher);
                        current.signal();
                        Assert.assertSame(pooled, next(dispatcher, IOOperation.READ));
                        dispatcher.registerChannel(pooled, IOOperation.READ);
                    }
                }
            }
        });
    }

    private static IODispatcher<Context> dispatcher(AtomicLong clock) {
        return dispatcher(clock, fd -> new Context().of(fd));
    }

    private static IODispatcher<Context> dispatcher(AtomicLong clock, IOContextFactory<Context> factory) {
        return IODispatchers.create(new DefaultIODispatcherConfiguration() {
            @Override
            public int getBindPort() {
                return 0;
            }

            @Override
            public MillisecondClock getClock() {
                return clock::get;
            }

            @Override
            public long getHeartbeatInterval() {
                return 10;
            }
        }, factory);
    }

    private static Context next(IODispatcher<Context> dispatcher, int expected) {
        final AtomicReference<Context> found = new AtomicReference<>();
        final long deadline = System.nanoTime() + 5_000_000_000L;
        while (found.get() == null) {
            Assert.assertTrue("missing I/O operation " + expected, System.nanoTime() < deadline);
            dispatcher.run();
            dispatcher.processIOQueue((operation, ctx, ignored) -> {
                Assert.assertEquals(expected, operation);
                found.set(ctx);
                return true;
            });
        }
        return found.get();
    }

    private static void quiet(IODispatcher<Context> dispatcher) {
        for (int i = 0; i < 8; i++) {
            dispatcher.run();
            dispatcher.drainIOQueue((operation, ctx, ignored) -> {
                Assert.fail("unexpected I/O operation " + operation);
                return false;
            });
        }
    }

    private static final class Context extends IOContext<Context> {
        Context() {
            super(PlainSocketFactory.INSTANCE, NetworkFacadeImpl.INSTANCE, LogFactory.getLog(Context.class));
        }

        void readByte() {
            final long buffer = Unsafe.malloc(1, MemoryTag.NATIVE_DEFAULT);
            try {
                final long deadline = System.nanoTime() + 5_000_000_000L;
                int received;
                while ((received = Net.recv(getFd(), buffer, 1)) == 0) {
                    Assert.assertTrue("byte sent on peer socket", System.nanoTime() < deadline);
                    Thread.onSpinWait();
                }
                Assert.assertEquals(1, received);
            } finally {
                Unsafe.free(buffer, 1, MemoryTag.NATIVE_DEFAULT);
            }
        }
    }
}
