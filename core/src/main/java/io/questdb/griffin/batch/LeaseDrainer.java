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

package io.questdb.griffin.batch;

import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.NanosecondClock;
import org.jetbrains.annotations.Nullable;

/**
 * Stages leases removed under a gather monitor and returns them to their owning drivers outside the monitor.
 */
final class LeaseDrainer {
    private final @Nullable NanosecondClock clock;
    private final ObjList<BatchLease> draining = new ObjList<>();
    private final @Nullable ExchangeEvidence evidence;
    private final Object monitor;
    private final ObjList<BatchLease> released = new ObjList<>();
    private boolean isDraining;
    private int waiters;

    LeaseDrainer(Object monitor) {
        this(monitor, null, null);
    }

    LeaseDrainer(Object monitor, @Nullable NanosecondClock clock, @Nullable ExchangeEvidence evidence) {
        this.monitor = monitor;
        this.clock = clock;
        this.evidence = evidence;
    }

    void add(BatchLease lease) {
        released.add(lease);
    }

    /**
     * Drains leases already claimed via {@link #tryBeginDrain()} outside {@link #monitor}, looping until no more leases
     * remain staged.
     */
    @Nullable Throwable drainOwned(@Nullable Throwable failure) {
        final boolean isTimed = OrderedGather.IS_LOCK_TIMED && clock != null && evidence != null;
        while (true) {
            try {
                for (int i = draining.size() - 1; i >= 0; i--) {
                    final BatchLease lease = draining.getQuick(i);
                    draining.setQuick(i, null);
                    try {
                        lease.getOwner().addFreeLease(lease);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                }
                draining.clear();
            } catch (Throwable th) {
                draining.clear();
                synchronized (monitor) {
                    isDraining = false;
                    if (waiters > 0) {
                        monitor.notifyAll();
                    }
                }
                throw th;
            }
            synchronized (monitor) {
                final long lockAcquired = isTimed ? clock.getTicks() : 0;
                try {
                    if (released.size() == 0) {
                        isDraining = false;
                        if (waiters > 0) {
                            monitor.notifyAll();
                        }
                        return failure;
                    }
                    draining.addAll(released);
                    released.clear();
                } finally {
                    if (isTimed) {
                        evidence.addLockHold(clock.getTicks() - lockAcquired);
                    }
                }
            }
        }
    }

    void reset() {
        isDraining = false;
        waiters = 0;
        released.clear();
        draining.clear();
    }

    @Nullable Throwable returnReleased(@Nullable Throwable failure, boolean isWaitingForDrain) {
        boolean isInterrupted = false;
        final boolean isTimed = OrderedGather.IS_LOCK_TIMED && clock != null && evidence != null;
        final boolean isOwned;
        try {
            synchronized (monitor) {
                if (isWaitingForDrain) {
                    while (isDraining) {
                        waiters++;
                        try {
                            monitor.wait();
                        } catch (InterruptedException e) {
                            isInterrupted = true;
                        } finally {
                            waiters--;
                        }
                    }
                }
                final long lockAcquired = isTimed ? clock.getTicks() : 0;
                try {
                    isOwned = tryBeginDrain();
                } finally {
                    if (isTimed) {
                        evidence.addLockHold(clock.getTicks() - lockAcquired);
                    }
                }
            }
            return isOwned ? drainOwned(failure) : failure;
        } finally {
            if (isInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Claims drain ownership while the caller already holds {@link #monitor}, transferring any staged leases into
     * {@link #draining}. Returns {@code true} if the caller must subsequently call {@link #drainOwned} after releasing
     * {@link #monitor}.
     */
    boolean tryBeginDrain() {
        if (isDraining || released.size() == 0) {
            return false;
        }
        isDraining = true;
        draining.addAll(released);
        released.clear();
        return true;
    }
}
