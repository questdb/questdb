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
import org.jetbrains.annotations.Nullable;

/**
 * Coordinates morsel claims, phase progression, completion, and failure tracking for a {@link DriverSegment}.
 * {@link LoneMorselScheduler} implements the lock-free single-driver path; {@link MorselScheduler} implements
 * the cache-line-padded synchronized shared path for multi-driver and task-backed executions.
 */
interface MorselCoordinator {

    int claim(BatchDriver driver, int maxRows);

    boolean complete();

    boolean complete(int consumed, @Nullable ObjList<BatchDriver> wakeups);

    int end();

    void endInput();

    void endInput(int ordinal);

    void enter(int ordinal);

    boolean fail(int ordinal, Throwable th);

    int getClaimedCount();

    long getClaimedRows();

    int getFailedMorsel();

    int getPhase();

    boolean hasClaimWaiters();

    boolean hasMorselInFlight();

    boolean hasPendingClaim();

    boolean isComplete();

    boolean isErrorForgettable();

    boolean isInputEnded(int ordinal);

    boolean isPreparationDue(boolean isAhead);

    boolean needsMorsel(int ordinal);

    void openPhases(int openPhases, @Nullable ObjList<BatchDriver> wakeups);

    default void refreshClaimWindow() {
    }

    default void reset(SegmentDelivery delivery, SegmentRows rows) {
        reset(delivery, rows, null);
    }

    void reset(SegmentDelivery delivery, SegmentRows rows, @Nullable PlanAnalysis metrics);

    void resumeClaims(int consumed, ObjList<BatchDriver> wakeups);

    void skipTo(int phase);

    void stop();

    void throwIfFailed();
}
