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

import io.questdb.std.ObjList;
import io.questdb.std.datetime.NanosecondClock;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * Tracks drivers parked inside a gather while retaining decode pages and evicts those pages in place outside the
 * gather monitor, preserving the acyclic {@code Gather -> QueryBudget.lock} lock order.
 */
final class ParkedPageEvictor {
    private static final byte STATE_EVICTING_PAGES = 4;
    private static final byte STATE_HEAD_PARKED = 8;
    private static final byte STATE_HOLDING_PAGES = 2;
    private static final byte STATE_PARKED = 1;
    private final @Nullable NanosecondClock clock;
    private final @Nullable ExchangeEvidence evidence;
    private final Object monitor;
    private final ObjList<BatchDriver> parkedDrivers;
    private final byte[] states;
    private int holdingCount;

    ParkedPageEvictor(Object monitor, int maxDriverCount) {
        this(monitor, maxDriverCount, null, null);
    }

    ParkedPageEvictor(Object monitor, int maxDriverCount, @Nullable NanosecondClock clock, @Nullable ExchangeEvidence evidence) {
        this.monitor = monitor;
        this.clock = clock;
        this.evidence = evidence;
        this.states = new byte[maxDriverCount];
        this.parkedDrivers = new ObjList<>(maxDriverCount);
        this.parkedDrivers.setPos(maxDriverCount);
    }

    void clear() {
        Arrays.fill(states, (byte) 0);
        if (holdingCount > 0) {
            for (int i = 0, n = parkedDrivers.size(); i < n; i++) {
                parkedDrivers.setQuick(i, null);
            }
            holdingCount = 0;
        }
    }

    boolean consumeWakeEviction(int driverIndex) {
        final boolean isEvicting = (states[driverIndex] & STATE_EVICTING_PAGES) != 0;
        clearHolding(driverIndex);
        return isEvicting;
    }

    void evictParkedPages(@Nullable QueryBudget.Handle budgetHandle) {
        BatchDriver singleDriver = null;
        QueryTaskGroup.Task singleTask = null;
        ObjList<BatchDriver> multiDrivers = null;
        ObjList<QueryTaskGroup.Task> multiTasks = null;
        final boolean isTimed = OrderedGather.IS_LOCK_TIMED && clock != null && evidence != null;
        synchronized (monitor) {
            final long lockAcquired = isTimed ? clock.getTicks() : 0;
            try {
                if (holdingCount > 0) {
                    final QueryBudget budget = budgetHandle != null ? budgetHandle.getBudget() : null;
                    for (int i = 0, n = states.length; i < n; i++) {
                        final byte state = states[i];
                        if ((state & (STATE_HOLDING_PAGES | STATE_EVICTING_PAGES)) != STATE_HOLDING_PAGES) {
                            continue;
                        }
                        final BatchDriver driver = parkedDrivers.getQuick(i);
                        if (driver == null || ((state & STATE_HEAD_PARKED) != 0
                                && (budget == null || !budget.hasOtherDecodeDrivers(driver.getSegment())))) {
                            continue;
                        }
                        final QueryTaskGroup.Task task = driver.captureTask();
                        if (task == null) {
                            continue;
                        }
                        states[i] = (byte) (state | STATE_EVICTING_PAGES);
                        if (singleTask == null) {
                            singleDriver = driver;
                            singleTask = task;
                        } else {
                            if (multiTasks == null) {
                                multiDrivers = new ObjList<>(n);
                                multiTasks = new ObjList<>(n);
                                multiDrivers.add(singleDriver);
                                multiTasks.add(singleTask);
                            }
                            multiDrivers.add(driver);
                            multiTasks.add(task);
                        }
                    }
                }
            } finally {
                if (isTimed) {
                    evidence.addLockHold(clock.getTicks() - lockAcquired);
                }
            }
        }
        if (multiTasks != null) {
            for (int i = 0, n = multiTasks.size(); i < n; i++) {
                multiDrivers.getQuick(i).evictParkedPagesInPlace(multiTasks.getQuick(i));
            }
        } else if (singleTask != null) {
            singleDriver.evictParkedPagesInPlace(singleTask);
        }
    }

    boolean isHeadParked(int driverIndex) {
        return (states[driverIndex] & STATE_HEAD_PARKED) != 0;
    }

    boolean isParked(int driverIndex) {
        return (states[driverIndex] & STATE_PARKED) != 0;
    }

    void markUnparked(int driverIndex) {
        states[driverIndex] &= ~STATE_PARKED;
    }

    void park(BatchDriver driver, boolean isPublished, boolean isKeepingPagesAllowed, boolean isHead) {
        final int index = driver.getDriverIndex();
        if (isKeepingPagesAllowed && driver.hasPages()) {
            if ((states[index] & STATE_HOLDING_PAGES) == 0) {
                holdingCount++;
            }
            states[index] = (byte) (STATE_PARKED | STATE_HOLDING_PAGES | (isHead ? STATE_HEAD_PARKED : 0));
            parkedDrivers.setQuick(index, driver);
            if (isPublished) {
                driver.parkPublishedKeepingPages();
            } else {
                driver.parkKeepingPages();
            }
        } else {
            clearHolding(index);
            states[index] = STATE_PARKED;
            if (isPublished) {
                driver.parkPublished();
            } else {
                driver.park();
            }
        }
    }

    boolean reparkAfterPageEviction(BatchDriver driver, boolean isStopped) {
        final int index = driver.getDriverIndex();
        if (!isStopped && !driver.getSegment().isStopped() && (states[index] & STATE_PARKED) != 0) {
            clearHolding(index);
            driver.park();
            return true;
        }
        return false;
    }

    private void clearHolding(int index) {
        if ((states[index] & STATE_HOLDING_PAGES) != 0) {
            assert holdingCount > 0;
            holdingCount--;
        }
        states[index] &= ~(STATE_HOLDING_PAGES | STATE_EVICTING_PAGES | STATE_HEAD_PARKED);
        parkedDrivers.setQuick(index, null);
    }
}
