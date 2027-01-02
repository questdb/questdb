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

import io.questdb.griffin.QueryPendingException;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Lock-free {@link MorselCoordinator} for a single driver executing on the owner thread with no
 * concurrent sibling drivers or waiter queues ({@link DriverSegment.Mode#DIRECT},
 * {@link DriverSegment.Mode#ALONE}, and {@link DriverSegment.Mode#LEADING} before lead ends).
 */
final class LoneMorselScheduler implements MorselCoordinator {
    long claimedRows;
    int consumed;
    SegmentDelivery delivery;
    int end;
    @Nullable Throwable error;
    int errorOrdinal;
    boolean hasInputEnded;
    int inFlight;
    boolean isClaiming;
    boolean isErrorForgettable;
    boolean isPhaseBarred;
    boolean isPhaseSolo;
    @Nullable PlanAnalysis metrics;
    int next;
    int openPhases;
    @Nullable BatchDriver pendingClaim;
    int phase;
    SegmentRows rows;
    @Nullable BatchDriver soloDriver;

    @Override
    public int claim(BatchDriver driver, int maxRows) {
        while (next < end) {
            if (phase >= openPhases) {
                return MorselScheduler.UNPREPARED;
            }
            isPhaseBarred = false;
            if (isPhaseSolo) {
                soloDriver = driver;
            }
            final DriverPipeline pipeline = driver.getPipeline();
            final boolean claimed;
            try {
                claimed = pipeline.claim(phase, nextMorselRows(maxRows));
            } catch (QueryPendingException e) {
                isClaiming = true;
                pendingClaim = driver;
                throw e;
            } catch (Throwable th) {
                isClaiming = false;
                pendingClaim = null;
                throw th;
            }
            if (isClaiming || pendingClaim != null) {
                isClaiming = false;
                pendingClaim = null;
            }
            if (claimed) {
                claimedRows += pipeline.claimedRows();
                inFlight++;
                return next++;
            }
            final int nextPhase = rows.nextPhase(phase);
            if (nextPhase < rows.getPhaseCount()) {
                startPhase(nextPhase);
            } else {
                end = Math.min(end, next);
            }
        }
        if (pendingClaim == driver) {
            isClaiming = false;
            pendingClaim = null;
        }
        return MorselScheduler.EXHAUSTED;
    }

    @Override
    public boolean complete() {
        inFlight--;
        return false;
    }

    @Override
    public boolean complete(int consumed, @Nullable ObjList<BatchDriver> wakeups) {
        if (consumed > this.consumed) {
            this.consumed = consumed;
        }
        inFlight--;
        return false;
    }

    @Override
    public int end() {
        return end;
    }

    @Override
    public void endInput() {
        end = Math.min(end, next);
        hasInputEnded = true;
    }

    @Override
    public void endInput(int ordinal) {
        end = Math.min(end, ordinal);
        if (isErrorForgettable && errorOrdinal >= ordinal) {
            error = null;
            isErrorForgettable = false;
        }
    }

    @Override
    public void enter(int ordinal) {
        next = Math.max(next, ordinal + 1);
        inFlight++;
    }

    @Override
    public boolean fail(int ordinal, Throwable th) {
        final boolean isForgettable = MorselScheduler.isForgettableFailure(th);
        final boolean isNeeded = !isForgettable || needsMorsel(ordinal);
        if (isNeeded) {
            recordFailure(ordinal, th, isForgettable);
            end = Math.min(end, ordinal + 1);
        }
        inFlight--;
        return isNeeded;
    }

    @Override
    public int getClaimedCount() {
        return next;
    }

    @Override
    public long getClaimedRows() {
        return claimedRows;
    }

    @Override
    public int getFailedMorsel() {
        return error != null ? errorOrdinal : -1;
    }

    @Override
    public int getPhase() {
        return phase;
    }

    @Override
    public boolean hasClaimWaiters() {
        return false;
    }

    @Override
    public boolean hasMorselInFlight() {
        return inFlight > 0;
    }

    @Override
    public boolean hasPendingClaim() {
        return pendingClaim != null;
    }

    @Override
    public boolean isComplete() {
        return next >= end && inFlight == 0 && !isClaiming;
    }

    @Override
    public boolean isErrorForgettable() {
        return isErrorForgettable;
    }

    @Override
    public boolean isInputEnded(int ordinal) {
        return hasInputEnded || (ordinal >= 0 ? ordinal : next) >= end;
    }

    @Override
    public boolean isPreparationDue(boolean isAhead) {
        return phase >= openPhases && next < end && (isAhead || inFlight == 0);
    }

    @Override
    public boolean needsMorsel(int ordinal) {
        return ordinal < end && !hasInputEnded;
    }

    @Override
    public void openPhases(int openPhases, @Nullable ObjList<BatchDriver> wakeups) {
        this.openPhases = openPhases;
        if (phase >= openPhases) {
            end = Math.min(end, next);
        } else {
            startPhase(phase);
        }
    }

    @Override
    public void reset(SegmentDelivery delivery, SegmentRows rows, @Nullable PlanAnalysis metrics) {
        this.delivery = delivery;
        this.rows = rows;
        this.metrics = metrics;
        claimedRows = 0;
        phase = openPhases = 0;
        hasInputEnded = isPhaseBarred = isPhaseSolo = false;
        isClaiming = false;
        pendingClaim = null;
        soloDriver = null;
        next = consumed = inFlight = 0;
        end = errorOrdinal = Integer.MAX_VALUE;
        isErrorForgettable = false;
        error = null;
    }

    @Override
    public void resumeClaims(int consumed, ObjList<BatchDriver> wakeups) {
        if (consumed > this.consumed) {
            this.consumed = consumed;
        }
    }

    @Override
    public void skipTo(int phase) {
        assert !isClaiming && phase > this.phase;
        this.phase = phase;
        claimedRows = 0;
    }

    @Override
    public void stop() {
        isClaiming = false;
        pendingClaim = null;
        end = Math.min(end, next);
        isErrorForgettable = false;
        error = null;
    }

    @Override
    public void throwIfFailed() {
        if (error != null) {
            Unsafe.getUnsafe().throwException(error);
        }
    }

    void adoptFrom(MorselScheduler shared) {
        shared.copyToLone(this);
    }

    private int nextMorselRows(int maxRows) {
        return Math.min(Math.min(maxRows, delivery.morselRowLimit(next)), rows.morselRowLimit(phase));
    }

    private void recordFailure(int ordinal, Throwable th, boolean isForgettable) {
        if (!isForgettable) {
            if (error == null || isErrorForgettable || ordinal < errorOrdinal) {
                errorOrdinal = ordinal;
                isErrorForgettable = false;
                error = th;
            }
        } else if (ordinal < errorOrdinal && (error == null || isErrorForgettable)) {
            errorOrdinal = ordinal;
            isErrorForgettable = true;
            error = th;
        }
    }

    private void startPhase(int phase) {
        this.phase = phase;
        claimedRows = 0;
        isPhaseBarred = rows.waitsForEarlierPhases(phase);
        isPhaseSolo = rows.isSolo(phase);
        soloDriver = null;
    }
}
