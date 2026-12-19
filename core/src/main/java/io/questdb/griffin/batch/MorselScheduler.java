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

import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

final class MorselScheduler {
    static final int EXHAUSTED = -1;
    static final int WAIT = -2;
    private final ObjList<BatchDriver> claimWaiters = new ObjList<>();
    private final AsyncQueryErrorState error = new AsyncQueryErrorState("unexpected filter error");
    private final ObjList<BatchDriver> windowWaiters = new ObjList<>();
    private boolean claiming;
    private int consumed;
    private volatile int end;
    private int errorOrdinal;
    private int inFlight;
    private int next;
    private BatchDriver pendingClaim;
    private int window;

    int claim(BatchDriver driver, int maxRows) {
        synchronized (this) {
            if (next >= end) {
                return EXHAUSTED;
            }
            if (next - consumed >= window) {
                park(windowWaiters, driver);
                return WAIT;
            }
            if (claiming && pendingClaim != driver) {
                park(claimWaiters, driver);
                return WAIT;
            }
            claiming = true;
            pendingClaim = null;
        }
        boolean more = false;
        Throwable failure = null;
        try {
            more = driver.claim(maxRows);
        } catch (QueryPendingException e) {
            if (driver.hasPendingWait()) {
                synchronized (this) {
                    pendingClaim = driver;
                }
                throw e;
            }
            failure = e;
        } catch (Throwable th) {
            failure = th;
        }
        final int ordinal;
        final BatchDriver waiter;
        synchronized (this) {
            claiming = false;
            if (next >= end) {
                return EXHAUSTED;
            }
            if (!more) {
                if (failure != null) {
                    recordFailure(next, failure);
                }
                end = next;
                return EXHAUSTED;
            }
            ordinal = next++;
            inFlight++;
            waiter = next - consumed < window ? claimWaiters.getLast() : null;
            if (waiter != null) {
                claimWaiters.remove(claimWaiters.size() - 1);
            }
        }
        if (waiter != null) {
            waiter.wakeIfParked();
        }
        return ordinal;
    }

    synchronized void complete() {
        inFlight--;
    }

    int end() {
        return end;
    }

    synchronized void fail(int ordinal, Throwable th) {
        if (ordinal < end) {
            recordFailure(ordinal, th);
            end = ordinal + 1;
        }
        inFlight--;
    }

    synchronized boolean hasClaimWaiters() {
        return !claiming && claimWaiters.size() > 0;
    }

    synchronized boolean isComplete() {
        return next >= end && inFlight == 0 && !claiming;
    }

    void reset(int window) {
        this.window = window;
        next = consumed = inFlight = 0;
        end = errorOrdinal = Integer.MAX_VALUE;
        error.clear();
    }

    synchronized void resumeClaims(int consumed, ObjList<BatchDriver> wakeups) {
        this.consumed = consumed;
        if (!claiming) {
            wakeups.addAll(claimWaiters);
            claimWaiters.clear();
        }
        if (next - consumed < window || next >= end) {
            wakeups.addAll(windowWaiters);
            windowWaiters.clear();
        }
    }

    synchronized void stop() {
        claiming = false;
        pendingClaim = null;
        claimWaiters.clear();
        windowWaiters.clear();
        end = next;
        error.clear();
    }

    synchronized void stopAfter(int ordinal) {
        end = Math.min(end, ordinal + 1);
        if (errorOrdinal > ordinal) {
            error.clear();
        }
    }

    void throwIfFailed() {
        if (error.hasError()) {
            error.throwError();
        }
    }

    private static void park(ObjList<BatchDriver> waiters, BatchDriver driver) {
        driver.park();
        waiters.add(driver);
    }

    private void recordFailure(int ordinal, Throwable th) {
        if (ordinal < errorOrdinal) {
            errorOrdinal = ordinal;
            error.clear();
            error.setError(th);
        }
    }
}
