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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

/**
 * The timestamp of the first row of an execution that has one, which anchors the grid of a SAMPLE BY ALIGN TO FIRST
 * OBSERVATION, for the stages of all drivers that bucket the rows, see {@link SampleByBuckets}. The rows arrive in the
 * order of their timestamps, so it is in the first morsel that has any: a driver that finds a timestamp waits until every
 * morsel before its own ended without one, or a driver of an earlier morsel found one. The driver of the first morsel
 * waits for no one, and the others only until it has its first row, or filtered them all out.
 */
public final class FirstObservation {
    // the morsels before passedEnd that have not ended without a timestamp, ascending: each has a driver of its own, as a
    // driver claims its next morsel after all that were claimed before
    private final IntList open = new IntList();
    private final AsyncQueryProgressState progress = new AsyncQueryProgressState();
    // the morsels whose drivers wait
    private final IntList waiting = new IntList();
    private boolean isAlone;
    private boolean isOpen;
    private @Nullable PlanAnalysis metrics;
    // the morsel after the last one that ended without a timestamp
    private int passedEnd;
    // written once per execution: either seeded single-threaded before drivers start, or under the lock
    private volatile long timestamp = Numbers.LONG_NULL;

    /**
     * Returns the first observation, once {@code timestamp} is the first one that the driver of morsel {@code ordinal} finds
     * there. A driver that has to wait for others does so through {@code wait}, and calls again with the same values when
     * it goes on.
     */
    long find(int ordinal, long timestamp, ProgressWait wait) {
        wait.resume();
        while (true) {
            wait.observe();
            final long first = firstOrWait(ordinal, timestamp);
            if (first != Numbers.LONG_NULL) {
                return first;
            }
            wait.await();
        }
    }

    /**
     * Whether a single driver runs the execution, so no cross-driver synchronization is needed.
     */
    boolean isAlone() {
        return isAlone;
    }

    /**
     * Whether at least one driver opened this coordinator for the current execution.
     */
    boolean isOpen() {
        return isOpen;
    }

    /**
     * A wait for an observation, which one driver uses.
     */
    ProgressWait newWait() {
        return new ProgressWait(progress);
    }

    /**
     * Opens for the next execution, which each of its drivers does when the grid aligns to the first observation.
     */
    synchronized void open() {
        if (!isOpen) {
            isOpen = true;
            open.clear();
            waiting.clear();
            passedEnd = 0;
            timestamp = Numbers.LONG_NULL;
            if (metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS, 1);
            }
        }
    }

    /**
     * Lock-free read of the first observation timestamp once seeded or resolved, or {@link Numbers#LONG_NULL}.
     */
    long peek() {
        return timestamp;
    }

    /**
     * Ends morsel {@code ordinal}, which had no timestamp.
     */
    void pass(int ordinal) {
        if (timestamp != Numbers.LONG_NULL) {
            return;
        }
        synchronized (this) {
            if (timestamp != Numbers.LONG_NULL) {
                return;
            }
            final int first = firstOpen();
            if (ordinal < passedEnd) {
                open.remove(ordinal);
            } else {
                for (int i = passedEnd; i < ordinal; i++) {
                    open.add(i);
                }
                passedEnd = ordinal + 1;
            }
            final int next = firstOpen();
            if (next == first || !waiting.contains(next)) {
                return;
            }
        }
        progress.signalProgress();
    }

    /**
     * Ends the execution, once its drivers stopped, clearing execution state.
     */
    synchronized void release() {
        isOpen = false;
        metrics = null;
        open.clear();
        waiting.clear();
        passedEnd = 0;
        timestamp = Numbers.LONG_NULL;
    }

    /**
     * Resets state on the owner thread before an execution opens its drivers.
     */
    void resetForOpen(@Nullable PlanAnalysis metrics) {
        this.metrics = metrics;
        isOpen = false;
        isAlone = false;
        open.clear();
        waiting.clear();
        passedEnd = 0;
        timestamp = Numbers.LONG_NULL;
    }

    /**
     * Seeds the exact first observation on the owner thread before drivers start.
     */
    void seed(long origin) {
        assert origin != Numbers.LONG_NULL : "seeded first observation must be non-null";
        assert isOpen && !isAlone : "seeding requires an open multi-driver first observation";
        timestamp = origin;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS, 1);
        }
    }

    /**
     * Records the active driver count chosen for the open execution, before drivers open.
     */
    void setDriverCount(int drivers) {
        isAlone = drivers <= 1;
    }

    /**
     * The first morsel that has not ended without a timestamp.
     */
    private int firstOpen() {
        return open.size() > 0 ? open.getQuick(0) : passedEnd;
    }

    /**
     * Returns the first observation, which is {@code timestamp} when no earlier morsel has one, or NULL when the driver of
     * morsel {@code ordinal} has to wait for an earlier one. Looks and enrols the driver under one lock: a driver that
     * found the observation in between would see no one to wake.
     */
    private long firstOrWait(int ordinal, long timestamp) {
        synchronized (this) {
            if (this.timestamp != Numbers.LONG_NULL) {
                return this.timestamp;
            }
            if (ordinal != firstOpen()) {
                if (!waiting.contains(ordinal)) {
                    waiting.add(ordinal);
                }
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS, 1);
                }
                return Numbers.LONG_NULL;
            }
            this.timestamp = timestamp;
            if (waiting.size() == 0) {
                return timestamp;
            }
        }
        progress.signalProgress();
        return timestamp;
    }
}
