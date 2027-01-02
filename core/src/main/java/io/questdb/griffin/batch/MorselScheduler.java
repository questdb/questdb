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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.batch.scan.AtomicFrameSlice;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Hands out the morsels of the rows of a driver segment in order, one claim at a time. A claim that only cuts a morsel
 * from a frame that a scan has open does so under the lock. Any other may open a file, read a serial input or wait for a
 * read, so the driver that claims holds the claim, outside the lock, until its source claimed the next morsel. A driver
 * that finds the claim held while its holder computes spins for a short while, since a claim usually takes
 * microseconds and a park costs a round trip through the scheduler, and parks once the spin ends or at once while the
 * holder waits with saved state. A claim that ends wakes the driver that waited longest, and the consumer wakes enough
 * waiting drivers to match available window slots once the window opens, see {@link #resumeClaims}.
 * <p>
 * The drivers read the rows in phases, one after another, see {@link SegmentRows}. A driver that finds no morsel left in
 * a phase goes on with the next one while other drivers complete theirs, unless that phase waits: until every morsel of
 * the phases before it completed, as the unmatched rows of a FULL join wait for every probe; or until the consumer
 * prepared it. A consumer that may not read every row does so once it took those before the phase, so that a phase behind
 * the last row it reads costs nothing; any other as soon as a driver waits for the phase. The driver then parks until the
 * last morsel ends or the consumer opens the phase, see {@link #openPhases}.
 */
final class MorselScheduler extends MorselSchedulerTrailingPadding implements MorselCoordinator {
    static final int EXHAUSTED = -1;
    // the driver would have to wait, which it does without decode pages: it lets go of them and claims again
    static final int HOLDS_PAGES = -5;
    // the driver parked, and the consumer prepares the phase it waits for once no morsel is in flight
    static final int UNPREPARED = -2;
    static final int WAIT = -3;
    // untimed initial spins before touching System.nanoTime() when another driver holds a brief claim
    private static final int CLAIM_FAST_SPINS = 64;
    // the spins of a driver that waits for a claim between two looks at the clock
    private static final int CLAIM_SPINS = 128;
    // how long a driver spins for a claim before it parks: the holder opens a frame of mapped files in about a microsecond.
    // One that takes longer opens the files, or lost its core, which drivers that go on spinning would keep from it
    private static final long CLAIM_SPIN_NANOS = 20_000L;
    private static final int PHASE_ENDED = -4;
    private final ObjList<BatchDriver> claimWaiters = new ObjList<>(0);
    private final AsyncQueryErrorState error = new AsyncQueryErrorState("unexpected filter error");
    // the drivers that wait to read the current phase
    private final ObjList<BatchDriver> phaseWaiters = new ObjList<>(0);
    private final ObjList<BatchDriver> windowWaiters = new ObjList<>(0);
    // head indices for O(1) FIFO pops from the waiter queues
    private int claimWaitersHead;
    private int phaseWaitersHead;
    private int windowWaitersHead;
    // the rows of the current phase that drivers claimed, which only the claim changes
    private long claimedRows;
    private int consumed;
    private SegmentDelivery delivery;
    private int errorOrdinal;
    // 128-byte padded atomic count of morsels currently in flight (isolated from claim-hot and read-mostly cache lines)
    private final AtomicInFlight inFlight = new AtomicInFlight();
    // volatile mirrors of waiter-queue emptiness for lock-free fast paths
    private volatile boolean hasClaimWaiters;
    private volatile boolean hasPhaseWaiters;
    // whether the recorded failure is a row-level error that may be forgotten when a LIMIT needs no rows from its morsel
    private boolean isErrorForgettable;
    // whether the current phase waits until the morsels in flight, those of the phases before it, completed
    private boolean isPhaseBarred;
    private boolean isPhaseSolo;
    private @Nullable PlanAnalysis metrics;
    private int next;
    // the phases before it are open: the consumer prepared those that need it
    private int openPhases;
    // the phase the next claim reads
    private int phase;
    private SegmentRows rows;
    // the driver that alone reads the current phase, or null
    private @Nullable BatchDriver soloDriver;
    // upper bound on the next ordinal already accounted for by previously woken waiters
    private int wokenNext;

    /**
     * Returns whether {@code th} is a row-level error that a consumer (such as LIMIT) may forget when its morsel is
     * unneeded. Wait failures, cancellations, out-of-memory errors, environment {@link CairoException} subclasses,
     * fatal errors, kernel defects, and internal Java defects are never forgettable.
     */
    static boolean isForgettableFailure(Throwable th) {
        if (!(th instanceof RuntimeException failure)
                || !BatchOperator.isRowError(failure)
                || DriverSegment.isDefect(failure)) {
            return false;
        }
        if (failure instanceof CairoException ce) {
            return !ce.isWaitFailure()
                    && !ce.isCancellation()
                    && ce.getClass() == CairoException.class;
        }
        return !(failure instanceof NullPointerException
                || failure instanceof IllegalStateException
                || failure instanceof IndexOutOfBoundsException
                || failure instanceof ClassCastException);
    }

    @Override
    public int claim(BatchDriver driver, int maxRows) {
        while (true) {
            final int ordinal = claimOnce(driver, maxRows);
            if (ordinal != PHASE_ENDED) {
                return ordinal;
            }
        }
    }

    @Override
    public boolean hasPendingClaim() {
        return pendingClaim != null;
    }

    /**
     * Ends a morsel in flight, and returns whether it was the last one before a phase that the consumer must prepare. The
     * last one before a phase that waited for it wakes the drivers that wait to read the phase, or, after a failure, to
     * find that no morsel is left.
     */
    @Override
    public boolean complete() {
        return complete(0, null);
    }

    /**
     * Ends a morsel in flight, advances {@code consumed} if the delivery retired empty completed head slots,
     * wakes any claim and window waiters now eligible into {@code wakeups}, and returns whether this was the
     * last morsel before a phase that the consumer must prepare.
     */
    @Override
    public boolean complete(int consumed, @Nullable ObjList<BatchDriver> wakeups) {
        final boolean isDecremented;
        if (window == Integer.MAX_VALUE && delivery.canClaimAhead() && !hasClaimWaiters) {
            if (inFlight.decrementAndGet() > 0) {
                return false;
            }
            isDecremented = true;
        } else {
            isDecremented = false;
        }
        final boolean isPreparationDue;
        synchronized (this) {
            if (consumed > this.consumed) {
                this.consumed = consumed;
            }
            if (wakeups != null) {
                wakeEligibleClaimAndWindowWaiters(wakeups);
            }
            final int remaining = isDecremented ? inFlight.get() : inFlight.decrementAndGet();
            if (remaining > 0 || phaseWaitersHead == phaseWaiters.size()) {
                return false;
            }
            isPreparationDue = isPreparationDue(false);
        }
        wakeWaiters(false);
        return isPreparationDue;
    }

    /**
     * The ordinal from which on the consumer needs no morsel, those in flight included.
     */
    @Override
    public int end() {
        return end;
    }

    /**
     * Ends the input, see {@link DriverSegment#endInput()}, and wakes waiting drivers. The morsels claimed
     * so far stay before {@link #end()}, as the consumer reads what the drivers found in them.
     */
    @Override
    public void endInput() {
        synchronized (this) {
            retireAtomicFrame();
            end = Math.min(end, next);
            hasInputEnded = true;
        }
        wakeWaiters(true);
    }

    /**
     * Ends the input before morsel {@code ordinal}, see {@link DriverSegment#endInput(int)}, forgets the failure of a morsel
     * from there on, and wakes waiting drivers.
     */
    @Override
    public void endInput(int ordinal) {
        synchronized (this) {
            retireAtomicFrame();
            end = Math.min(end, ordinal);
            if (isErrorForgettable && errorOrdinal >= ordinal) {
                error.clear();
                isErrorForgettable = false;
            }
        }
        wakeWaiters(true);
    }

    /**
     * Enters morsel {@code ordinal} of another segment, whose driver hands out its rows, see {@link HandedOutInput}, in place
     * of a claim. The morsels that the drivers claim follow it.
     */
    @Override
    public synchronized void enter(int ordinal) {
        assert activeAtomicFrame == null;
        next = Math.max(next, ordinal + 1);
        inFlight.increment();
    }

    /**
     * Records the failure of morsel {@code ordinal}, the last one of the execution unless an earlier one fails, and ends
     * it as {@link #complete()} does. Returns false, and records nothing, when the consumer needs no more of the morsel.
     */
    @Override
    public boolean fail(int ordinal, Throwable th) {
        final boolean isNeeded;
        final boolean isExhausted;
        final boolean isForgettable = isForgettableFailure(th);
        synchronized (this) {
            retireAtomicFrame();
            isNeeded = !isForgettable || needsMorsel(ordinal);
            if (isNeeded) {
                recordFailure(ordinal, th, isForgettable);
                end = Math.min(end, ordinal + 1);
            }
            isExhausted = next >= end;
        }
        complete();
        if (isExhausted) {
            wakeWaiters(true);
        }
        return isNeeded;
    }

    /**
     * The number of morsels that drivers claimed.
     */
    @Override
    public synchronized int getClaimedCount() {
        final AtomicFrameSlice atomic = activeAtomicFrame;
        return atomic != null ? atomic.getBaseOrdinal() + atomic.claimedCount() : next;
    }

    @Override
    public synchronized long getClaimedRows() {
        final AtomicFrameSlice atomic = activeAtomicFrame;
        return atomic != null ? claimedRows + atomic.rowsForClaimedSlices(atomic.claimedCount()) : claimedRows;
    }

    /**
     * The morsel whose failure the consumer meets, or -1.
     */
    @Override
    public synchronized int getFailedMorsel() {
        return error.hasError() ? errorOrdinal : -1;
    }

    @Override
    public synchronized boolean isErrorForgettable() {
        return isErrorForgettable;
    }

    @Override
    public synchronized int getPhase() {
        return phase;
    }

    @Override
    public synchronized boolean hasClaimWaiters() {
        return !isClaiming && claimWaitersHead < claimWaiters.size();
    }

    @Override
    public synchronized boolean hasMorselInFlight() {
        return inFlight.get() > 0;
    }

    @Override
    public synchronized boolean isComplete() {
        return activeAtomicFrame == null && next >= end && inFlight.get() == 0 && !isClaiming;
    }

    /**
     * Whether the consumer needs no more rows of morsel {@code ordinal}, or with -1 no other morsel.
     */
    @Override
    public boolean isInputEnded(int ordinal) {
        if (!hasInputEnded && end == Integer.MAX_VALUE && ordinal < Integer.MAX_VALUE) {
            return false;
        }
        synchronized (this) {
            return hasInputEnded || (ordinal >= 0 ? ordinal : getClaimedCount()) >= end;
        }
    }

    /**
     * Whether the drivers claimed every morsel before a phase that the consumer must prepare, and completed them, unless the
     * consumer prepares it {@code isAhead}, beside the drivers that still read one.
     */
    @Override
    public synchronized boolean isPreparationDue(boolean isAhead) {
        return phase >= openPhases && next < end && (isAhead || inFlight.get() == 0);
    }

    /**
     * Whether the consumer needs the rows of morsel {@code ordinal} that its driver has not read.
     */
    @Override
    public boolean needsMorsel(int ordinal) {
        return ordinal < end && !hasInputEnded;
    }

    /**
     * Opens the phases before {@code openPhases}, which the consumer prepared as far as they need it, and adds the drivers
     * that wait for them to {@code wakeups}. The drivers find no morsel left when the current phase is none of them.
     */
    @Override
    public synchronized void openPhases(int openPhases, @Nullable ObjList<BatchDriver> wakeups) {
        this.openPhases = openPhases;
        if (phase >= openPhases) {
            retireAtomicFrame();
            end = Math.min(end, next);
        } else {
            startPhase(phase);
        }
        if (wakeups == null) {
            return;
        }
        if (next < end && isPhaseSolo) {
            if (phaseWaitersHead < phaseWaiters.size()) {
                wakeups.add(pollPhaseWaiter());
            }
        } else {
            drainWaiters(phaseWaiters, phaseWaitersHead, wakeups);
            phaseWaitersHead = 0;
            hasPhaseWaiters = false;
        }
        if (next >= end) {
            drainWaiters(windowWaiters, windowWaitersHead, wakeups);
            windowWaitersHead = 0;
            if (!isClaiming) {
                drainWaiters(claimWaiters, claimWaitersHead, wakeups);
                claimWaitersHead = 0;
                hasClaimWaiters = false;
            }
        }
    }

    @Override
    public synchronized void refreshClaimWindow() {
        if (delivery != null) {
            this.window = delivery.claimWindow();
        }
    }

    /**
     * Starts an execution whose drivers read {@code rows}, as far ahead of their consumer as {@code delivery} lets them, in
     * morsels as {@link SegmentRows#nextMorselRows} cuts them. No phase is open yet, see {@link #openPhases}.
     */
    @Override
    public void reset(SegmentDelivery delivery, SegmentRows rows, @Nullable PlanAnalysis metrics) {
        this.delivery = delivery;
        this.window = delivery.claimWindow();
        this.rows = rows;
        this.metrics = metrics;
        activeAtomicFrame = null;
        claimedRows = 0;
        phase = openPhases = 0;
        hasInputEnded = isPhaseBarred = isPhaseSolo = false;
        isClaiming = false;
        pendingClaim = null;
        soloDriver = null;
        next = consumed = wokenNext = 0;
        inFlight.set(0);
        end = errorOrdinal = Integer.MAX_VALUE;
        isErrorForgettable = false;
        claimWaiters.clear();
        phaseWaiters.clear();
        windowWaiters.clear();
        claimWaitersHead = phaseWaitersHead = windowWaitersHead = 0;
        hasClaimWaiters = false;
        hasPhaseWaiters = false;
        error.clear();
    }

    @Override
    public synchronized void resumeClaims(int consumed, ObjList<BatchDriver> wakeups) {
        if (consumed > this.consumed) {
            this.consumed = consumed;
        }
        wakeEligibleClaimAndWindowWaiters(wakeups);
    }

    /**
     * Passes over the phases before {@code phase}, which hold no row, while no driver claims.
     */
    @Override
    public synchronized void skipTo(int phase) {
        assert !isClaiming && activeAtomicFrame == null && phase > this.phase;
        this.phase = phase;
        claimedRows = 0;
    }

    @Override
    public synchronized void stop() {
        retireAtomicFrame();
        isClaiming = false;
        pendingClaim = null;
        wokenNext = 0;
        claimWaiters.clear();
        phaseWaiters.clear();
        windowWaiters.clear();
        claimWaitersHead = phaseWaitersHead = windowWaitersHead = 0;
        hasClaimWaiters = false;
        hasPhaseWaiters = false;
        end = Math.min(end, next);
        isErrorForgettable = false;
        error.clear();
    }

    @Override
    public void throwIfFailed() {
        if (error.hasError()) {
            error.throwError();
        }
    }

    /**
     * Adopts live scheduler state from {@code lone} on the owner thread when promoting a single-driver or
     * leading execution to {@link DriverSegment.Mode#PARALLEL} before any worker task starts.
     */
    synchronized void adoptFrom(LoneMorselScheduler lone) {
        this.delivery = lone.delivery;
        this.window = lone.delivery.claimWindow();
        this.rows = lone.rows;
        this.metrics = lone.metrics;
        this.activeAtomicFrame = null;
        this.claimedRows = lone.claimedRows;
        this.phase = lone.phase;
        this.openPhases = lone.openPhases;
        this.hasInputEnded = lone.hasInputEnded;
        this.isPhaseBarred = lone.isPhaseBarred;
        this.isPhaseSolo = lone.isPhaseSolo;
        this.isClaiming = lone.isClaiming;
        this.pendingClaim = lone.pendingClaim;
        this.soloDriver = lone.soloDriver;
        this.next = lone.next;
        this.consumed = lone.consumed;
        this.inFlight.set(lone.inFlight);
        this.wokenNext = 0;
        this.end = lone.end;
        this.claimWaiters.clear();
        this.phaseWaiters.clear();
        this.windowWaiters.clear();
        this.claimWaitersHead = this.phaseWaitersHead = this.windowWaitersHead = 0;
        this.hasClaimWaiters = false;
        this.hasPhaseWaiters = false;
        this.error.clear();
        this.errorOrdinal = Integer.MAX_VALUE;
        this.isErrorForgettable = false;
        if (lone.error != null) {
            recordFailure(lone.errorOrdinal, lone.error, lone.isErrorForgettable);
        }
    }

    /**
     * Copies pre-start state into {@code lone} on the owner thread before any sibling tasks exist.
     */
    synchronized void copyToLone(LoneMorselScheduler lone) {
        assert activeAtomicFrame == null && !error.hasError() && claimWaitersHead == claimWaiters.size()
                && phaseWaitersHead == phaseWaiters.size() && windowWaitersHead == windowWaiters.size();
        lone.delivery = this.delivery;
        lone.rows = this.rows;
        lone.metrics = this.metrics;
        lone.claimedRows = this.claimedRows;
        lone.phase = this.phase;
        lone.openPhases = this.openPhases;
        lone.hasInputEnded = this.hasInputEnded;
        lone.isPhaseBarred = this.isPhaseBarred;
        lone.isPhaseSolo = this.isPhaseSolo;
        lone.isClaiming = this.isClaiming;
        lone.pendingClaim = this.pendingClaim;
        lone.soloDriver = this.soloDriver;
        lone.next = this.next;
        lone.consumed = this.consumed;
        lone.inFlight = this.inFlight.get();
        lone.end = this.end;
        lone.errorOrdinal = Integer.MAX_VALUE;
        lone.isErrorForgettable = false;
        lone.error = null;
    }

    /**
     * Claims a morsel as {@link #claim} does, or returns {@link #PHASE_ENDED} when the phase has no more morsels and
     * another one, or the same again, follows it.
     */
    private int claimOnce(BatchDriver driver, int maxRows) {
        final AtomicFrameSlice atomic = activeAtomicFrame;
        if (atomic != null && window == Integer.MAX_VALUE && !hasInputEnded && end == Integer.MAX_VALUE) {
            inFlight.increment();
            final long prev = atomic.tryClaimRaw();
            if (prev >= 0) {
                final int slice = (int) prev;
                if (slice < atomic.getSliceCount()) {
                    try {
                        driver.getPipeline().claimAtomicSlice(atomic, slice);
                    } catch (Throwable th) {
                        releaseFailedAtomicClaim(driver);
                        throw th;
                    }
                    return atomic.getBaseOrdinal() + slice;
                }
            }
            if (inFlight.decrementAndGet() == 0 && onZeroInFlight()) {
                driver.getSegment().signal();
            }
        }
        final int claimed;
        final int morselRows;
        boolean isPatient = true;
        while (true) {
            boolean isWakingExhausted = false;
            boolean isWakingAllClaims = false;
            int fastOutcome = Integer.MIN_VALUE;
            BatchDriver fastWaiter = null;
            AtomicFrameSlice lockedAtomic = null;
            int lockedSlice = -1;
            synchronized (this) {
                final AtomicFrameSlice currentAtomic = activeAtomicFrame;
                if (currentAtomic != null) {
                    if (currentAtomic != atomic && window == Integer.MAX_VALUE && !hasInputEnded && end == Integer.MAX_VALUE && !isPhaseClosed(driver)) {
                        final long prev = currentAtomic.tryClaimRaw();
                        if (prev >= 0 && (int) prev < currentAtomic.getSliceCount()) {
                            inFlight.increment();
                            lockedAtomic = currentAtomic;
                            lockedSlice = (int) prev;
                        } else {
                            retireAtomicFrame();
                        }
                    } else {
                        retireAtomicFrame();
                    }
                }
                if (lockedAtomic != null) {
                    // Claimed under lock from a newly published AtomicFrameSlice; materialize outside lock.
                } else if (next >= end) {
                    if (pendingClaim == driver) {
                        // the input ended while the driver waited with the claim
                        isClaiming = false;
                        pendingClaim = null;
                        isWakingExhausted = true;
                    } else if (!isClaiming && (claimWaitersHead < claimWaiters.size()
                            || windowWaitersHead < windowWaiters.size()
                            || phaseWaitersHead < phaseWaiters.size())) {
                        isWakingExhausted = true;
                    }
                    if (!isWakingExhausted) {
                        return EXHAUSTED;
                    }
                } else if (isPhaseClosed(driver)) {
                    return park(phaseWaiters, driver, phase >= openPhases ? UNPREPARED : WAIT);
                } else if (pendingClaim != driver && isWindowFull()) {
                    // who waits with the claim had room for a morsel, and others wait for it
                    return park(windowWaiters, driver, WAIT);
                } else if (!isClaiming || pendingClaim == driver) {
                    enterPhase(driver);
                    if (isClaiming || !driver.getPipeline().canClaimAtOnce(phase)) {
                        if (!isClaiming && metrics != null) {
                            metrics.addMetric(PlanAnalysis.Metric.HELD_CLAIMS, 1);
                        }
                        isClaiming = true;
                        pendingClaim = null;
                        claimed = phase;
                        morselRows = nextMorselRows(maxRows);
                        break;
                    }
                    final int stepRows = nextMorselRows(maxRows);
                    boolean hasMore = false;
                    Throwable fastFailure = null;
                    try {
                        hasMore = driver.getPipeline().claim(phase, stepRows);
                    } catch (Throwable th) {
                        fastFailure = th;
                    }
                    if (hasMore) {
                        fastOutcome = onClaimed(driver.getPipeline());
                        if (tryPublishAtomicFrameLocked(driver.getPipeline(), phase, maxRows)) {
                            isWakingAllClaims = claimWaitersHead < claimWaiters.size();
                        } else {
                            fastWaiter = takeClaimWaiter();
                        }
                    } else if (fastFailure != null) {
                        recordFailure(next, fastFailure, isForgettableFailure(fastFailure));
                        end = Math.min(end, next);
                        fastOutcome = EXHAUSTED;
                    } else {
                        leavePhase(rows.nextPhase(phase));
                        fastOutcome = next < end ? PHASE_ENDED : EXHAUSTED;
                        if (fastOutcome == PHASE_ENDED && !isPhaseClosed(null)) {
                            fastWaiter = takeClaimWaiter();
                        }
                    }
                } else if (pendingClaim != null || !isPatient) {
                    // a holder that waits with saved state holds the claim for a read or another pipeline: park at once
                    return park(claimWaiters, driver, WAIT);
                }
            }
            if (lockedAtomic != null) {
                try {
                    driver.getPipeline().claimAtomicSlice(lockedAtomic, lockedSlice);
                } catch (Throwable th) {
                    releaseFailedAtomicClaim(driver);
                    throw th;
                }
                return lockedAtomic.getBaseOrdinal() + lockedSlice;
            }
            if (fastOutcome != Integer.MIN_VALUE) {
                if (isWakingAllClaims) {
                    wakeWaiters(true);
                } else if (fastWaiter != null) {
                    fastWaiter.wakeIfParked();
                }
                if (fastOutcome < 0) {
                    wakeWaiters(fastOutcome == EXHAUSTED);
                }
                return fastOutcome;
            }
            if (isWakingExhausted) {
                wakeWaiters(true);
                return EXHAUSTED;
            }
            isPatient = awaitClaim();
        }
        boolean more = false;
        Throwable failure = null;
        try {
            more = driver.claim(claimed, morselRows);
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
        final int nextPhase = more ? claimed : rows.nextPhase(claimed);
        BatchDriver waiter = null;
        boolean isWakingAllClaims = false;
        synchronized (this) {
            isClaiming = false;
            if (next >= end) {
                if (failure != null && !isForgettableFailure(failure)) {
                    recordFailure(next, failure, false);
                }
                ordinal = EXHAUSTED;
            } else if (more) {
                ordinal = onClaimed(driver.getPipeline());
                if (tryPublishAtomicFrameLocked(driver.getPipeline(), claimed, maxRows)) {
                    isWakingAllClaims = claimWaitersHead < claimWaiters.size();
                } else {
                    waiter = takeClaimWaiter();
                }
            } else {
                if (failure != null) {
                    recordFailure(next, failure, isForgettableFailure(failure));
                    end = Math.min(end, next);
                } else {
                    leavePhase(nextPhase);
                }
                ordinal = next < end ? PHASE_ENDED : EXHAUSTED;
                if (ordinal == PHASE_ENDED && !isPhaseClosed(null)) {
                    waiter = takeClaimWaiter();
                }
            }
        }
        if (isWakingAllClaims) {
            wakeWaiters(true);
        } else if (waiter != null) {
            waiter.wakeIfParked();
        }
        if (ordinal < 0) {
            wakeWaiters(ordinal == EXHAUSTED);
        }
        return ordinal;
    }

    private void retireAtomicFrame() {
        final AtomicFrameSlice atomic = activeAtomicFrame;
        if (atomic != null) {
            activeAtomicFrame = null;
            final int claimed = atomic.close();
            next = atomic.getBaseOrdinal() + claimed;
            claimedRows += atomic.rowsForClaimedSlices(claimed);
            atomic.unclaimRemaining(claimed);
        }
    }

    private boolean tryPublishAtomicFrameLocked(DriverPipeline pipeline, int currentPhase, int maxRows) {
        if (activeAtomicFrame != null
                || window != Integer.MAX_VALUE
                || !delivery.canClaimAhead()
                || delivery.canEndInput()
                || isPhaseBarred
                || isPhaseSolo
                || end != Integer.MAX_VALUE
                || hasInputEnded
                || isClaiming) {
            return false;
        }
        final AtomicFrameSlice published = pipeline.tryPublishAtomicFrame(currentPhase, nextMorselRows(maxRows), next);
        if (published == null) {
            return false;
        }
        activeAtomicFrame = published;
        return true;
    }

    private boolean onZeroInFlight() {
        final boolean hasWaiters;
        final boolean shouldSignal;
        synchronized (this) {
            if (inFlight.get() > 0) {
                return false;
            }
            hasWaiters = phaseWaitersHead < phaseWaiters.size();
            shouldSignal = isPreparationDue(false) || isComplete();
        }
        if (hasWaiters) {
            wakeWaiters(false);
        }
        return shouldSignal;
    }

    private void releaseFailedAtomicClaim(BatchDriver driver) {
        if (inFlight.decrementAndGet() == 0 && onZeroInFlight()) {
            driver.getSegment().signal();
        }
    }

    private int availableWindowSlots(int effectiveNext) {
        if (window == Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        final int inWindow = effectiveNext - consumed;
        if (inWindow >= window) {
            return 0;
        }
        if (!delivery.canClaimAhead()) {
            return inWindow <= 0 ? 1 : 0;
        }
        return window - inWindow;
    }

    /**
     * Spins while another driver holds the claim outside the lock, and returns false when that takes long.
     */
    private boolean awaitClaim() {
        for (int i = 0; i < CLAIM_FAST_SPINS; i++) {
            if (!isClaiming || pendingClaim != null) {
                return true;
            }
            Thread.onSpinWait();
        }
        final long start = System.nanoTime();
        do {
            for (int i = 0; i < CLAIM_SPINS; i++) {
                if (!isClaiming || pendingClaim != null) {
                    return true;
                }
                Thread.onSpinWait();
            }
        } while (System.nanoTime() - start < CLAIM_SPIN_NANOS);
        return false;
    }

    /**
     * Has {@code driver} claim from the current phase, which waits for no morsel of its own.
     */
    private void enterPhase(BatchDriver driver) {
        isPhaseBarred = false;
        if (isPhaseSolo) {
            soloDriver = driver;
        }
    }

    /**
     * Whether {@code driver} cannot claim from the current phase yet: the consumer has not opened it, it waits for the
     * morsels in flight, or another driver reads it alone. {@code driver} is null for a driver that has claimed nothing
     * from the phase.
     */
    private boolean isPhaseClosed(@Nullable BatchDriver driver) {
        return phase >= openPhases || isPhaseBarred && inFlight.get() > 0 || soloDriver != null && soloDriver != driver;
    }

    /**
     * Whether the drivers read as far ahead of their consumer as they may.
     */
    private boolean isWindowFull() {
        return next - consumed >= window || next > consumed && !delivery.canClaimAhead();
    }

    /**
     * Goes on with {@code nextPhase} once the current phase has no more morsels, or ends the input.
     */
    private void leavePhase(int nextPhase) {
        if (nextPhase < rows.getPhaseCount()) {
            startPhase(nextPhase);
            if (isPhaseClosed(null) && claimWaitersHead < claimWaiters.size()) {
                drainWaiters(claimWaiters, claimWaitersHead, phaseWaiters);
                claimWaitersHead = 0;
                hasClaimWaiters = false;
                hasPhaseWaiters = phaseWaitersHead < phaseWaiters.size();
            }
        } else {
            end = Math.min(end, next);
        }
    }

    /**
     * The most rows of the next morsel, no more than {@code maxRows}.
     */
    private int nextMorselRows(int maxRows) {
        return Math.min(Math.min(maxRows, delivery.morselRowLimit(next)), rows.morselRowLimit(phase));
    }

    /**
     * Counts the morsel that {@code pipeline} claimed, and returns its ordinal.
     */
    private int onClaimed(DriverPipeline pipeline) {
        claimedRows += pipeline.claimedRows();
        inFlight.increment();
        return next++;
    }

    private void recordFailure(int ordinal, Throwable th, boolean isForgettable) {
        if (!isForgettable) {
            if (!error.hasError() || isErrorForgettable || ordinal < errorOrdinal) {
                errorOrdinal = ordinal;
                isErrorForgettable = false;
                error.clear();
                error.setError(th);
            }
        } else if (ordinal < errorOrdinal && (!error.hasError() || isErrorForgettable)) {
            errorOrdinal = ordinal;
            isErrorForgettable = true;
            error.clear();
            error.setError(th);
        }
    }

    private static void drainWaiters(ObjList<BatchDriver> waiters, int head, ObjList<BatchDriver> out) {
        for (int i = head, n = waiters.size(); i < n; i++) {
            out.add(waiters.getQuick(i));
        }
        waiters.clear();
    }

    /**
     * Parks {@code driver} among {@code waiters} and returns {@code outcome}, or {@link #HOLDS_PAGES} as long as the driver
     * holds the pages of its last morsel.
     */
    private int park(ObjList<BatchDriver> waiters, BatchDriver driver, int outcome) {
        if (driver.hasPages()) {
            return HOLDS_PAGES;
        }
        if (wokenNext > next) {
            wokenNext--;
        }
        driver.park();
        waiters.add(driver);
        if (waiters == claimWaiters) {
            hasClaimWaiters = true;
        } else if (waiters == phaseWaiters) {
            hasPhaseWaiters = true;
        }
        return outcome;
    }

    private BatchDriver pollClaimWaiter() {
        final BatchDriver waiter = claimWaiters.getQuick(claimWaitersHead);
        claimWaiters.setQuick(claimWaitersHead++, null);
        if (claimWaitersHead == claimWaiters.size()) {
            claimWaiters.clear();
            claimWaitersHead = 0;
            hasClaimWaiters = false;
        }
        return waiter;
    }

    private BatchDriver pollPhaseWaiter() {
        final BatchDriver waiter = phaseWaiters.getQuick(phaseWaitersHead);
        phaseWaiters.setQuick(phaseWaitersHead++, null);
        if (phaseWaitersHead == phaseWaiters.size()) {
            phaseWaiters.clear();
            phaseWaitersHead = 0;
            hasPhaseWaiters = false;
        }
        return waiter;
    }

    private BatchDriver pollWindowWaiter() {
        final BatchDriver waiter = windowWaiters.getQuick(windowWaitersHead);
        windowWaiters.setQuick(windowWaitersHead++, null);
        if (windowWaitersHead == windowWaiters.size()) {
            windowWaiters.clear();
            windowWaitersHead = 0;
        }
        return waiter;
    }

    /**
     * The driver that waited longest, which claims next, or null.
     */
    private @Nullable BatchDriver takeClaimWaiter() {
        if (isClaiming || claimWaitersHead == claimWaiters.size() || isWindowFull()) {
            return null;
        }
        final BatchDriver waiter = pollClaimWaiter();
        if (window < Integer.MAX_VALUE) {
            wokenNext = Math.max(wokenNext, next + 1);
        }
        return waiter;
    }

    private void startPhase(int phase) {
        this.phase = phase;
        claimedRows = 0;
        isPhaseBarred = rows.waitsForEarlierPhases(phase);
        isPhaseSolo = rows.isSolo(phase);
        soloDriver = null;
    }

    /**
     * Wakes at most as many claim/window waiters as free slots in the claim window once at least a quarter of the
     * window opens (or immediately when the consumer caught up to {@code next} or input is exhausted).
     */
    private void wakeEligibleClaimAndWindowWaiters(ObjList<BatchDriver> wakeups) {
        final boolean hasClaimWaiters = !isClaiming && claimWaitersHead < claimWaiters.size();
        final boolean hasWindowWaiters = windowWaitersHead < windowWaiters.size();
        if (!hasClaimWaiters && !hasWindowWaiters) {
            return;
        }
        if (next >= end) {
            if (hasClaimWaiters) {
                drainWaiters(claimWaiters, claimWaitersHead, wakeups);
                claimWaitersHead = 0;
                this.hasClaimWaiters = false;
            }
            if (hasWindowWaiters) {
                drainWaiters(windowWaiters, windowWaitersHead, wakeups);
                windowWaitersHead = 0;
            }
            return;
        }
        final int effectiveNext = Math.max(next, wokenNext);
        final int freeSlots = availableWindowSlots(effectiveNext);
        if (freeSlots <= 0) {
            return;
        }
        if (window < Integer.MAX_VALUE && next > consumed) {
            final int wakeThreshold = Math.min(Math.max(1, window >>> 2), 16);
            if (freeSlots < wakeThreshold) {
                return;
            }
        }
        final int budget = isClaiming && freeSlots < Integer.MAX_VALUE ? freeSlots - 1 : freeSlots;
        if (budget <= 0) {
            return;
        }
        int woken = 0;
        if (hasClaimWaiters) {
            while (woken < budget && claimWaitersHead < claimWaiters.size()) {
                wakeups.add(pollClaimWaiter());
                woken++;
            }
        }
        if (hasWindowWaiters) {
            while (woken < budget && windowWaitersHead < windowWaiters.size()) {
                wakeups.add(pollWindowWaiter());
                woken++;
            }
        }
        if (woken > 0 && window < Integer.MAX_VALUE) {
            wokenNext = effectiveNext + woken;
        }
    }

    /**
     * Wakes waiting drivers whose condition is now satisfied: phase waiters (when exhausted or the phase opened, waking
     * at most one driver for a solo phase), window waiters (when exhausted), and claim waiters (when {@code wakeClaim}
     * and no claim is held).
     */
    private void wakeWaiters(boolean wakeClaim) {
        boolean hasWokenSolo = false;
        while (true) {
            final BatchDriver waiter;
            synchronized (this) {
                if (phaseWaitersHead < phaseWaiters.size()
                        && (next >= end || (!isPhaseClosed(null) && (!isPhaseSolo || !hasWokenSolo)))) {
                    waiter = pollPhaseWaiter();
                    if (next < end && isPhaseSolo) {
                        hasWokenSolo = true;
                    }
                } else if (next >= end && windowWaitersHead < windowWaiters.size()) {
                    waiter = pollWindowWaiter();
                } else if (wakeClaim && !isClaiming && claimWaitersHead < claimWaiters.size() && (next >= end || !isWindowFull())) {
                    waiter = pollClaimWaiter();
                } else {
                    return;
                }
            }
            waiter.wakeIfParked();
        }
    }
}

@SuppressWarnings("unused")
abstract class MorselSchedulerHeaderPadding {
    // Plug the 4-byte gap after a 12-byte compressed-OOP header and pad 128 bytes beyond it
    // so HotSpot cannot backfill read-mostly fields onto cache line 0 with the object header.
    int hI0;
    long h00, h01, h02, h03, h04, h05, h06, h07;
    long h08, h09, h10, h11, h12, h13, h14, h15;
}

abstract class MorselSchedulerReadMostly extends MorselSchedulerHeaderPadding {
    volatile AtomicFrameSlice activeAtomicFrame;
    volatile int end;
    // whether a driver ended the input at once, see MorselScheduler#endInput()
    volatile boolean hasInputEnded;
    volatile int window;
}

@SuppressWarnings("unused")
abstract class MorselSchedulerPadding extends MorselSchedulerReadMostly {
    // Plug up to 7 bytes of superclass alignment gap before 8-byte longs so HotSpot cannot
    // backfill claim-hot fields onto the read-mostly cache line.
    byte pB0;
    short pS0;
    int pI0;
    long p00, p01, p02, p03, p04, p05, p06, p07;
    long p08, p09, p10, p11, p12, p13, p14, p15;
}

abstract class MorselSchedulerClaimHot extends MorselSchedulerPadding {
    // written under the lock; a driver that finds the claim held spins on it outside the lock
    volatile boolean isClaiming;
    // written under the lock; the holder of the claim while it waits with saved state
    volatile BatchDriver pendingClaim;
}

@SuppressWarnings("unused")
abstract class MorselSchedulerTrailingPadding extends MorselSchedulerClaimHot {
    // Plug superclass alignment gap before 8-byte longs so MorselScheduler fields cannot
    // backfill onto the claim-hot cache line.
    byte tB0;
    short tS0;
    int tI0;
    long p16, p17, p18, p19, p20, p21, p22, p23;
    long p24, p25, p26, p27, p28, p29, p30, p31;
}

@SuppressWarnings("unused")
abstract class AtomicInFlightLhsPadding {
    int hI0;
    long h00, h01, h02, h03, h04, h05, h06, h07;
    long h08, h09, h10, h11, h12, h13, h14, h15;
}

abstract class AtomicInFlightValue extends AtomicInFlightLhsPadding {
    volatile int value;
}

@SuppressWarnings("unused")
abstract class AtomicInFlightRhsPadding extends AtomicInFlightValue {
    int rI0;
    long r00, r01, r02, r03, r04, r05, r06, r07;
    long r08, r09, r10, r11, r12, r13, r14, r15;
}

final class AtomicInFlight extends AtomicInFlightRhsPadding {
    private static final VarHandle VALUE;

    static {
        try {
            VALUE = MethodHandles.lookup().findVarHandle(AtomicInFlightValue.class, "value", int.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    int decrementAndGet() {
        return (int) VALUE.getAndAdd(this, -1) - 1;
    }

    int get() {
        return value;
    }

    void increment() {
        VALUE.getAndAdd(this, 1);
    }

    void set(int v) {
        value = v;
    }
}
