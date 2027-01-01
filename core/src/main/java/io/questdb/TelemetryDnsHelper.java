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

package io.questdb;

import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8StringZ;
import org.jetbrains.annotations.NotNull;

import java.util.function.BooleanSupplier;

// Net.getAddrInfo() is an uninterruptible blocking native call. close() joins only when no native
// lookup is in flight so server shutdown never stalls on DNS; isBusy caps lookups to one thread,
// and run() frees any late addrinfo itself.
public final class TelemetryDnsHelper implements QuietCloseable {
    public static final long PENDING = -2L;
    public static final long UNRESOLVED = -1L;

    private static final long CLOSE_JOIN_TIMEOUT_NANOS = 100_000_000L;
    private static final long TERMINATION_CHECK_INTERVAL_MILLIS = 50L;
    private static final long TERMINATION_CHECK_INTERVAL_NANOS = 50_000_000L;

    private final @NotNull CharSequence host;
    private final @NotNull NetworkFacade nf;
    private final int port;
    private boolean isBusy;
    private boolean isClosed;
    private boolean isInNativeLookup;
    private boolean isWaiterWaiting;
    private long result = PENDING;
    private Thread worker;

    public TelemetryDnsHelper(@NotNull CharSequence host, int port) {
        this(host, port, NetworkFacadeImpl.INSTANCE);
    }

    public TelemetryDnsHelper(@NotNull CharSequence host, int port, @NotNull NetworkFacade nf) {
        this.host = host;
        this.port = port;
        this.nf = nf;
    }

    @Override
    public void close() {
        final Thread t;
        synchronized (this) {
            isClosed = true;
            notifyAll();
            t = isInNativeLookup ? null : worker;
        }
        if (t != null) {
            final long deadlineNanos = System.nanoTime() + CLOSE_JOIN_TIMEOUT_NANOS;
            boolean isInterrupted = false;
            try {
                while (t.isAlive()) {
                    final long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0L) {
                        return;
                    }
                    try {
                        t.join(remainingNanos / 1_000_000L, (int) (remainingNanos % 1_000_000L));
                    } catch (InterruptedException e) {
                        isInterrupted = true;
                    }
                }
            } finally {
                if (isInterrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    public long resolve(long timeoutNanos, @NotNull BooleanSupplier stopCheck) {
        if (stopCheck.getAsBoolean() || timeoutNanos <= 0L) {
            return PENDING;
        }

        final long deadlineNanos = System.nanoTime() + timeoutNanos;
        synchronized (this) {
            if (isClosed || isBusy) {
                return PENDING;
            }
            if (worker == null) {
                final Thread t = new Thread(this::run, "dns-resolver");
                t.setDaemon(true);
                t.setPriority(Thread.MIN_PRIORITY);
                t.start();
                worker = t;
            }
            isBusy = true;
            isWaiterWaiting = true;
            result = PENDING;
            notifyAll();

            try {
                while (!isClosed && !stopCheck.getAsBoolean() && result == PENDING) {
                    final long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0L) {
                        break;
                    }
                    final long waitMillis = remainingNanos >= TERMINATION_CHECK_INTERVAL_NANOS
                            ? TERMINATION_CHECK_INTERVAL_MILLIS
                            : (remainingNanos + 999_999L) / 1_000_000L;
                    try {
                        wait(waitMillis);
                    } catch (InterruptedException ignored) {
                    }
                }
                if (result != PENDING && !isClosed && !stopCheck.getAsBoolean()) {
                    final long addr = result;
                    result = PENDING;
                    return addr;
                }
                return PENDING;
            } finally {
                isWaiterWaiting = false;
                final long unclaimed = result;
                result = PENDING;
                if (unclaimed != PENDING && unclaimed != UNRESOLVED) {
                    nf.freeAddrInfo(unclaimed);
                }
            }
        }
    }

    private void run() {
        DirectUtf8Sink hostSink = null;
        DirectUtf8StringZ hostZ = null;
        try {
            while (true) {
                synchronized (this) {
                    while (!isClosed && (!isBusy || !isWaiterWaiting)) {
                        isBusy = false;
                        try {
                            wait();
                        } catch (InterruptedException ignored) {
                        }
                    }
                    if (isClosed) {
                        return;
                    }
                    if (hostZ != null) {
                        isInNativeLookup = true;
                    }
                }
                if (hostZ == null) {
                    hostSink = new DirectUtf8Sink(host.length() + 1);
                    hostSink.put(host);
                    hostSink.putAny((byte) 0);
                    hostZ = new DirectUtf8StringZ().of(hostSink.ptr());
                    synchronized (this) {
                        if (isClosed) {
                            return;
                        }
                        if (!isBusy || !isWaiterWaiting) {
                            isBusy = false;
                            continue;
                        }
                        isInNativeLookup = true;
                    }
                }
                final long addr = nf.getAddrInfo(hostZ, port);
                synchronized (this) {
                    isInNativeLookup = false;
                    isBusy = false;
                    if (isWaiterWaiting && !isClosed) {
                        result = addr;
                        notifyAll();
                    } else if (addr != UNRESOLVED) {
                        nf.freeAddrInfo(addr);
                    }
                }
            }
        } finally {
            Misc.free(hostSink);
            synchronized (this) {
                worker = null;
                isInNativeLookup = false;
                if (isBusy) {
                    isBusy = false;
                    result = UNRESOLVED;
                    notifyAll();
                }
            }
        }
    }
}
