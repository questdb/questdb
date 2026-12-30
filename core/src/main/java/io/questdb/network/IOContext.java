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

package io.questdb.network;

import io.questdb.log.Log;
import io.questdb.std.Mutable;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.NotNull;

public abstract class IOContext<T extends IOContext<T>> implements Mutable, QuietCloseable {
    private static final long DISCONNECTING_OFFSET = Unsafe.getFieldOffset(IOContext.class, "disconnecting");
    private static final long READ_WAKEUP_OFFSET = Unsafe.getFieldOffset(IOContext.class, "readWakeup");
    protected final Socket socket;
    boolean epollDetached;
    volatile ReadWakeup readWakeup;
    protected long heartbeatId = -1;
    // 0 while this lease of the context is live, flipped to 1 by the single caller that claims the
    // disconnect. of() resets it at every checkout so each connection starts unclaimed.
    private volatile int disconnecting = 0;
    private int disconnectReason;
    private volatile boolean initialized = false;

    // IMPORTANT: Keep subclass constructors lightweight!
    // Under high load, new context objects are created for each accepted connection.
    // Since connection acceptance runs on a single thread, slow constructors can
    // significantly degrade performance and throttle incoming connections.
    // To avoid this, defer context initialization to the doInit() method.
    protected IOContext(@NotNull SocketFactory socketFactory, NetworkFacade nf, Log log) {
        this.socket = socketFactory.newInstance(nf, log);
    }

    public final ReadWakeup beginReadWakeup() {
        final ReadWakeup previous = readWakeup;
        final ReadWakeup wakeup = new ReadWakeup(this);
        readWakeup = wakeup;
        if (previous != null) {
            previous.close();
        }
        return wakeup;
    }

    @Override
    public void clear() {
        _clear();
    }

    @Override
    public void close() {
        _clear();
    }

    public long getAndResetHeartbeatId() {
        long id = heartbeatId;
        heartbeatId = -1;
        return id;
    }

    public int getDisconnectReason() {
        return disconnectReason;
    }

    public long getFd() {
        return socket != null ? socket.getFd() : -1;
    }

    public Socket getSocket() {
        return socket;
    }

    public final void init() throws TlsSessionInitFailedException {
        if (!initialized) {
            doInit();
            initialized = true;
        }
    }

    public boolean invalid() {
        return socket.isClosed();
    }

    @SuppressWarnings("unchecked")
    public final T of(long fd) {
        clearReadWakeup();
        epollDetached = false;
        disconnecting = 0;
        socket.of(fd);
        return (T) this;
    }

    public ServerDisconnectException registerDispatcherDisconnect(int reason) {
        disconnectReason = reason;
        return ServerDisconnectException.INSTANCE;
    }

    public HeartBeatException registerDispatcherHeartBeat() {
        return HeartBeatException.INSTANCE;
    }

    public PeerIsSlowToWriteException registerDispatcherRead() {
        return PeerIsSlowToWriteException.INSTANCE;
    }

    public PeerIsSlowToReadException registerDispatcherWrite() {
        return PeerIsSlowToReadException.INSTANCE;
    }

    public void setHeartbeatId(long heartbeatId) {
        this.heartbeatId = heartbeatId;
    }

    /**
     * Atomically claims this context for disconnect. Returns {@code true} for the single caller that
     * wins the claim and must free it; {@code false} for any other caller, which must leave it alone.
     * This makes {@link AbstractIODispatcher#doDisconnect} idempotent when two threads reach it for the
     * same context concurrently -- e.g. {@code close()}'s pendingHeartbeats sweep racing a worker's
     * post-close {@code disconnect()}/{@code registerChannel()} -- so the context is freed exactly once.
     * The claim is reset per lease in {@link #of(long)}.
     */
    public boolean tryDisconnect() {
        return Unsafe.cas(this, DISCONNECTING_OFFSET, 0, 1);
    }

    private void clearReadWakeup() {
        final ReadWakeup wakeup = readWakeup;
        if (wakeup != null) {
            wakeup.close();
        }
    }

    private void _clear() {
        clearReadWakeup();
        epollDetached = false;
        heartbeatId = -1;
        socket.close();
        disconnectReason = -1;
        initialized = false;
    }

    /**
     * Initializes the state of the context object.
     * <p>
     * Override this method to perform any setup required.
     * Note that this method is called once per connection, but not on the thread
     * that accepts connections. Instead, it is invoked when the first I/O event
     * is dispatched for this context.
     * <p>
     * Avoid placing initialization logic in the context's constructor, as it may
     * negatively impact the database's ability to accept new connections under high load.
     *
     * @throws io.questdb.cairo.CairoException if initialization fails
     */
    protected void doInit() throws TlsSessionInitFailedException {
    }

    public static final class ReadWakeup implements QuietCloseable {
        final IOContext<?> context;
        private AbstractIODispatcher<?> dispatcher;
        private boolean delivered;
        private long operationId = -1;
        private boolean signalled;

        private ReadWakeup(IOContext<?> context) {
            this.context = context;
        }

        @Override
        public synchronized void close() {
            Unsafe.cas(context, READ_WAKEUP_OFFSET, this, null);
            delivered = true;
            dispatcher = null;
            operationId = -1;
        }

        public synchronized void signal() {
            if (!delivered && !signalled) {
                signalled = true;
                if (dispatcher != null) {
                    dispatcher.enqueueReadWakeup(this);
                }
            }
        }

        synchronized void arm(AbstractIODispatcher<?> dispatcher, long id) {
            if (!delivered) {
                this.dispatcher = dispatcher;
                operationId = id;
                if (signalled) {
                    dispatcher.enqueueReadWakeup(this);
                }
            }
        }

        synchronized boolean claim(long id) {
            if (!delivered && signalled && operationId == id && context.readWakeup == this) {
                delivered = true;
                return true;
            }
            return false;
        }

        synchronized void disarm() {
            dispatcher = null;
            operationId = -1;
            delivered |= signalled;
        }

        synchronized long operationId() {
            return operationId;
        }
    }
}
