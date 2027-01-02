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
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntConsumer;

/**
 * Delivers batches to a single consumer in morsel order. The gather counts the capacity of each distinct owner its
 * queued and borrowed batches read once, against the slot of the first batch that brought it. The head slot is bounded
 * by its own allowance; the other slots share the capacity for running ahead, which each unit of a morsel, the morsel
 * or a decode window of it, reserves before its driver produces it, so producers ahead of the head can never keep the
 * head from progressing. Under its lock the gather only moves leases and counts: leases that leave it are released,
 * and producers that wait for the capacity a release frees are woken, after unlocking.
 */
final class OrderedGather implements SegmentDelivery, QueryBudget.CapacityWaiter, QueryBudget.PageEvictor {
    static final long DEFAULT_SLOT_BYTE_LIMIT = 16 * 1024 * 1024;
    private static final long ADMIT_RESULT_HOLDS_PAGES = -2;
    private static final long ADMIT_RESULT_PARKED = -1;
    private static final int MAX_SLOT_LEASES = 64;
    private static final int MIN_MORSEL_ROWS = 10_000;
    private static final int TAKE_END = 2;
    private static final int TAKE_PENDING = 1;
    private static final int TAKE_READY = 0;
    // a producer that waits for capacity ahead of the head, for pages it measured, for pages it has not measured, which
    // another lookup's measure may let it take, for its morsel to become the head, or because its non-head slot already
    // holds at least enoughRows rows for the consumer
    private static final int WAIT_AHEAD = 0;
    private static final int WAIT_ENOUGH = 4;
    private static final int WAIT_HEAD = 3;
    private static final int WAIT_PAGES = 1;
    private static final int WAIT_UNMEASURED_PAGES = 2;
    private final int driverCount;
    // the gather's account of the capacity ahead of its head in the budget of its query under a memory limit
    private final QueryBudget.Handle aheadAccount = new QueryBudget.Handle(QueryBudget.Kind.GATHER, this);
    private final ObjList<BatchDriver> headWaiters = new ObjList<>();
    private final LeaseDrainer leaseDrainer;
    private final long ownedRowBytes;
    // the distinct owners of the storage the queued and borrowed leases read, each tagged with the ordinal of the slot
    // charged for its capacity
    private final OwnerTally owners = new OwnerTally();
    private final ParallelEncodeContext parallelEncode = new ParallelEncodeContext();
    private final ParkedPageEvictor pageEvictor;
    private MorselCoordinator scheduler;
    private final ObjList<Slot> slots;
    // the driver tasks a release of capacity of the query wakes, collected under the lock so a concurrent rewind
    // cannot be woken prematurely by a stale wakeup pass
    private final ObjList<QueryTaskGroup.Task> capacityWakeups = new ObjList<>();
    // the producers that wait ahead of the head, in the order they began to wait, with the morsel of each, what it waits
    // for, see WAIT_AHEAD, and the bytes it asked for
    private final LongList waitBytes = new LongList();
    private final IntList waitKinds = new IntList();
    private final IntList waitOrdinals = new IntList();
    private final ObjList<BatchDriver> waiters = new ObjList<>();
    private final int slotCount;
    private final int slotMask;
    private final int window;
    // the active claim lookahead limit (1 <= claimWindow <= window), narrowed under small LIMIT
    private volatile int claimWindow;
    // the capacity charged to the slots ahead of the head, their reservations included
    private long aheadBytes;
    // the pages of the file that the batches of the completed morsels ahead of the head keep, beside aheadBytes. Those of a
    // morsel in progress do not count, as its driver holds them: to wait would free none, and leave a driver idle
    private volatile long aheadPageBytes;
    // the test hook of the execution's engine told of each driver that parks in the gather, see BatchTestHooks
    private @Nullable IntConsumer gatherWaitObserver;
    // whether any waiter currently parked in this gather waits for decode pages
    private volatile boolean hasDecodeWaiters;
    // whether the last take found every morsel delivered
    private boolean isEnded;
    // whether the pages of one more morsel have no room ahead of the head beside what is there, see canClaimAhead
    private volatile boolean isFull;
    private boolean isStopped;
    // the pages of the last completed morsel that kept any
    private volatile long lastPageBytes;
    // the most storage a completed morsel held, which a morsel ahead of the head reserves and the head keeps free
    private long maxMorselBytes;
    private @Nullable PlanAnalysis metrics;
    private volatile int nextOrdinal;
    private long observedRetainedBytes;
    private long peakRetainedBytes;
    // the budget whose waiting exchanges the gather wakes when it unlocks, after it released capacity ahead of its head
    private @Nullable QueryBudget releasedAheadBudget;
    private BatchLease taken;
    // the largest unit a producer asked admission for, which the query keeps room for at the head
    private long unitBytes;
    private int waitedOrdinal;

    /**
     * A gather of the batches of {@code driverCount} drivers that claim their morsels through {@code scheduler}, whose
     * operators write {@code ownedRowBytes} for each row they read, or 0 when one of them cannot tell. The drivers of a
     * scan, {@code scan}, may run further ahead of the head.
     */
    OrderedGather(MorselCoordinator scheduler, boolean scan, int driverCount, long ownedRowBytes) {
        this.scheduler = scheduler;
        this.driverCount = driverCount;
        this.ownedRowBytes = ownedRowBytes;
        this.window = Math.max(Math.min((scan ? 4 : 2) * driverCount, 256), 2 * driverCount);
        this.slotCount = Numbers.ceilPow2(this.window);
        this.slotMask = this.slotCount - 1;
        this.claimWindow = this.window;
        this.slots = new ObjList<>(slotCount);
        for (int i = 0; i < slotCount; i++) {
            slots.add(new Slot());
        }
        this.leaseDrainer = new LeaseDrainer(this);
        this.pageEvictor = new ParkedPageEvictor(this, driverCount);
    }

    @Override
    public void setScheduler(MorselCoordinator scheduler) {
        this.scheduler = scheduler;
    }

    /**
     * Admits the morsel within the capacity for running ahead: the storage its operators write for its rows.
     */
    @Override
    public int admitMorsel(int ordinal, BatchDriver driver, int rows) {
        final long bytes = rows * ownedRowBytes;
        final long granted = admit(ordinal, driver, bytes, bytes, null);
        if (granted >= 0) {
            return ADMIT_OK;
        }
        return granted == ADMIT_RESULT_HOLDS_PAGES ? ADMIT_HOLDS_PAGES : ADMIT_PARKED;
    }

    /**
     * Reserves the decompressed pages that the next unit of morsel {@code ordinal} holds, {@code wanted} bytes for
     * {@code driver} in all, in the budget of the query, see {@link QueryBudget#reserveDecodePages}: the
     * driver of the head always may, so pages never keep the head from progressing, and a driver ahead of it while the
     * pages leave room for those of a head, and only for pages it measured, {@code isMeasured}. With {@code isWaiting},
     * a driver that may not parks until the head advances or the query releases capacity.
     */
    @Override
    public boolean admitPages(int ordinal, BatchDriver driver, long wanted, boolean isMeasured, boolean isWaiting) {
        synchronized (this) {
            // a driver reserves pages only under the limit that registered the gather with its budget
            final QueryBudget budget = aheadAccount.getBudget();
            assert budget != null;
            final boolean isHead = isStopped || ordinal == nextOrdinal;
            final boolean isWoken = driver.takeCapacityWake();
            if (budget.reserveDecodePages(driver.getPageAccount(), wanted, isHead, false, isMeasured, isWaiting ? this : null)) {
                return true;
            }
            if (isWaiting) {
                addWaiter(driver, ordinal, isMeasured ? WAIT_PAGES : WAIT_UNMEASURED_PAGES, wanted, isWoken);
            }
            return false;
        }
    }

    /**
     * Admits the window within the capacity for running ahead, at least a batch of its rows: the storage it decodes
     * and its operators write for its rows. A window ahead of the head that gets less than all of it is shortened.
     */
    @Override
    public int admitWindow(int ordinal, BatchDriver driver, DriverSource source, int windowRows) {
        final long rowBytes = source.windowRowBytes() + ownedRowBytes;
        final int leastRows = Math.min(windowRows, source.getBatchRows());
        final long granted = admit(ordinal, driver, leastRows * rowBytes, windowRows * rowBytes, source);
        if (granted < 0) {
            return granted == ADMIT_RESULT_HOLDS_PAGES ? ADMIT_HOLDS_PAGES : ADMIT_PARKED;
        }
        source.limitWindow((int) Math.min(windowRows, granted / rowBytes));
        return ADMIT_OK;
    }

    /**
     * The driver of the head always may keep its frames, and a driver ahead of it within the share of the pages.
     */
    @Override
    public boolean canKeepPages(int ordinal, BatchDriver driver) {
        synchronized (this) {
            final QueryBudget budget = aheadAccount.getBudget();
            assert budget != null;
            return !isStopped && budget.canKeepDecodePages(driver.getPageAccount(), driverCount == 1 || ordinal == nextOrdinal, false);
        }
    }

    /**
     * A driver takes the memory for the pages of a morsel as it claims it, so this is where the gather bounds them.
     */
    @Override
    public boolean canClaimAhead() {
        if (isFull) {
            return false;
        }
        final long pages = lastPageBytes;
        if (pages <= 0 || aheadPageBytes <= 0) {
            return true;
        }
        final QueryBudget budget = aheadAccount.getBudget();
        return budget == null || budget.availableGatherAheadBytes() >= pages;
    }

    @Override
    public int claimWindow() {
        return claimWindow;
    }

    /**
     * Bounds the active claim lookahead window to {@code limit} slots, clamped to {@code [1, window]},
     * without resizing the slot ring buffer.
     */
    synchronized void setClaimWindow(int limit) {
        this.claimWindow = Math.clamp(limit, 1, window);
    }

    /**
     * Completes morsel {@code ordinal} after its producer has ended it, retires contiguous empty completed head slots
     * when no lease is borrowed so selective filters do not stall on the claim window, adds any woken drivers to
     * {@code wakeups}, and returns whether it reached the head or exposed a ready head slot for {@link #take}.
     */
    @Override
    public int complete(int ordinal, ObjList<BatchDriver> wakeups) {
        final Slot slot = slot(ordinal);
        QueryBudget released = null;
        try {
            synchronized (this) {
                try {
                    if (isStopped) {
                        return COMPLETE_NONE;
                    }
                    returnReservation(ordinal);
                    maxMorselBytes = Math.max(maxMorselBytes, slot.bytes);
                    completeSlot(slot, ordinal);
                    if (ordinal != nextOrdinal) {
                        return COMPLETE_NONE;
                    }
                    boolean isAdvanced = false;
                    while (taken == null && nextOrdinal < scheduler.end()) {
                        final Slot head = slot(nextOrdinal);
                        if (!head.isComplete || head.size() > 0 || head.error.hasError()) {
                            break;
                        }
                        advance();
                        isAdvanced = true;
                    }
                    if (isAdvanced) {
                        drainHeadWaiterList(wakeups);
                        drainHeadWaiters(wakeups);
                    }
                    final int end = scheduler.end();
                    if (taken == null && (nextOrdinal >= end || slot(nextOrdinal).size() > 0 || slot(nextOrdinal).error.hasError())) {
                        return COMPLETE_HEAD_READY;
                    }
                    return COMPLETE_HEAD;
                } finally {
                    released = exitReleasing();
                }
            }
        } finally {
            wakeCapacityWaiters(released);
        }
    }

    @Override
    public int consumed() {
        return nextOrdinal;
    }

    /**
     * The decoded storage a window of a morsel may take: half a slot, so the head slot holds the window its consumer
     * reads and the next one.
     */
    @Override
    public long decodeWindowBytes() {
        return Math.max(2L, slotByteLimit() / 2);
    }

    @Override
    public void fail(int ordinal, Throwable error) {
        QueryBudget released = null;
        try {
            synchronized (this) {
                try {
                    if (!isStopped) {
                        returnReservation(ordinal);
                        final Slot slot = slot(ordinal);
                        slot.error.setError(error);
                        completeSlot(slot, ordinal);
                    }
                } finally {
                    released = exitReleasing();
                }
            }
        } finally {
            wakeCapacityWaiters(released);
        }
    }

    @Override
    public int getBatchWriterCount() {
        return driverCount + 1;
    }

    @Override
    public ParallelEncodeContext getParallelEncodeContext() {
        return parallelEncode;
    }

    /**
     * The consumer raises the failure of a morsel once it reaches the morsel, after the rows before it.
     */
    @Override
    public boolean isArrivalFailure() {
        return false;
    }

    @Override
    public boolean isEnded() {
        return isEnded;
    }

    @Override
    public int morselRowLimit() {
        if (ownedRowBytes == 0) {
            return Integer.MAX_VALUE;
        }
        final long rows = slotByteLimit() / ownedRowBytes;
        final int batchRows = BatchRuntime.BATCH_ROW_COUNT;
        return (int) Math.clamp(rows / batchRows * batchRows, MIN_MORSEL_ROWS, Integer.MAX_VALUE);
    }

    @Override
    public void evictParkedPages() {
        pageEvictor.evictParkedPages(aheadAccount);
    }

    @Override
    public synchronized boolean onWakeKeepingPages(BatchDriver driver) {
        final int index = driver.getDriverIndex();
        final boolean isHead = pageEvictor.isHeadParked(index);
        return pageEvictor.consumeWakeEviction(index) || mustReleasePages(driver, isHead);
    }

    @Override
    public synchronized boolean reparkAfterPageEviction(BatchDriver driver) {
        return pageEvictor.reparkAfterPageEviction(driver, isStopped);
    }

    @Override
    public boolean isWaitingForDecodePages() {
        return hasDecodeWaiters;
    }

    /**
     * Wakes the producers waiting for capacity ahead of the head or for decompressed pages in FIFO order while
     * capacity fits. Returns whether any producer still waits for future capacity releases.
     */
    @Override
    public boolean onCapacityReleased() {
        boolean isWaitingForCapacity = false;
        synchronized (this) {
            final QueryBudget budget = aheadAccount.getBudget();
            if (budget == null) {
                return false;
            }
            boolean hasAheadRoom = false;
            long aheadRoom = 0;
            boolean hasPageRoom = false;
            long pageRoom = 0;
            boolean isAheadAdmitted = true;
            boolean isPagesAdmitted = true;
            int kept = 0;
            for (int i = 0, n = waiters.size(); i < n; i++) {
                final int kind = waitKinds.getQuick(i);
                final long bytes = waitBytes.getQuick(i);
                final boolean isWoken;
                switch (kind) {
                    case WAIT_AHEAD -> {
                        if (isAheadAdmitted) {
                            if (!hasAheadRoom) {
                                aheadRoom = budget.availableGatherAheadBytes();
                                hasAheadRoom = true;
                            }
                            if (aheadRoom >= bytes) {
                                aheadRoom -= bytes;
                                isWoken = true;
                            } else {
                                isAheadAdmitted = false;
                                isWoken = false;
                            }
                        } else {
                            isWoken = false;
                        }
                    }
                    case WAIT_PAGES -> {
                        if (isPagesAdmitted) {
                            if (!hasPageRoom) {
                                pageRoom = budget.availableDecodePageBytes(false);
                                hasPageRoom = true;
                            }
                            if (pageRoom >= bytes) {
                                pageRoom -= bytes;
                                isWoken = true;
                            } else {
                                isPagesAdmitted = false;
                                isWoken = false;
                            }
                        } else {
                            isWoken = false;
                        }
                    }
                    // pages a driver measures only as it decodes them another lookup may have measured meanwhile
                    case WAIT_UNMEASURED_PAGES -> isWoken = true;
                    default -> isWoken = false;
                }
                if (isWoken) {
                    final BatchDriver driver = waiters.getQuick(i);
                    pageEvictor.markUnparked(driver.getDriverIndex());
                    driver.markCapacityWake();
                    capacityWakeups.add(driver.captureTask());
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.AHEAD_WAKES, 1);
                    }
                } else {
                    isWaitingForCapacity |= kind != WAIT_HEAD && kind != WAIT_ENOUGH;
                    moveWaiter(i, kept++);
                }
            }
            truncateWaiters(kept);
            updateFull();
        }
        try {
            for (int i = 0, n = capacityWakeups.size(); i < n; i++) {
                final QueryTaskGroup.Task wakeTask = capacityWakeups.getQuick(i);
                if (wakeTask != null) {
                    wakeTask.wakeIfParked();
                }
            }
        } finally {
            capacityWakeups.clear();
        }
        return isWaitingForCapacity;
    }

    @Override
    public int publish(BatchLease lease) {
        QueryBudget released = null;
        try {
            synchronized (this) {
                try {
                    if (isStopped) {
                        return PUBLISH_STOPPED;
                    }
                    final int ordinal = lease.getOrdinal();
                    final Slot slot = slot(ordinal);
                    final boolean isHead = ordinal == nextOrdinal;
                    final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
                    final DriverSource source = lease.getOwner().getSource();
                    // the capacity of the owners that no queued or borrowed lease reads yet, which the gather counts until it
                    // defers the lease
                    long bytes = 0;
                    // of it, that of a window which the lease publishes first ahead of the head, and the share kept for it
                    long windowBytes = 0;
                    long shares = 0;
                    for (int i = 0, n = leaseOwners.size(); i < n; i++) {
                        final BufferOwner owner = leaseOwners.getQuick(i);
                        final long share = isHead || owners.isCounted(owner) ? 0 : source.windowByteLimit(owner);
                        final long added = owners.add(owner, ordinal);
                        bytes += added;
                        if (share > 0) {
                            windowBytes += added;
                            shares += share;
                        }
                    }
                    // a lease that adds no storage to a slot that is not empty only counts against the slot's lease
                    // limit
                    final BatchDriver driver = lease.getOwner();
                    if (slot.size() > 0 && (bytes > 0 && slot.bytes + bytes > slotByteLimit() || slot.size() == MAX_SLOT_LEASES)) {
                        owners.remove(leaseOwners);
                        if (mustReleasePages(driver, isHead)) {
                            return PUBLISH_HOLDS_PAGES;
                        }
                        driver.takeCapacityWake();
                        // a slot ahead of the head drains once it is the head
                        if (isHead) {
                            pageEvictor.park(driver, false, true, true);
                            headWaiters.add(driver);
                            observeWait();
                        } else {
                            addWaiter(driver, ordinal, WAIT_HEAD, 0, false);
                        }
                        return PUBLISH_DEFERRED;
                    }
                    // the storage the unit reserved before producing it pays for the lease; what it grew past that is
                    // charged
                    long reserved = Math.min(bytes, slot.reserved);
                    long grown = bytes - reserved;
                    long returned = 0;
                    if (!isHead) {
                        // a window the lease publishes first pays with the share of the reservation the admissions kept
                        // for it, see admit: what it takes past that share is charged, and what it leaves of it goes back.
                        // The rest of the storage takes what is left of the reservation
                        shares = Math.min(shares, slot.reserved);
                        final long otherReserved = Math.min(bytes - windowBytes, slot.reserved - shares);
                        reserved = shares + otherReserved;
                        grown = Math.max(0, windowBytes - shares) + bytes - windowBytes - otherReserved;
                        returned = Math.max(0, shares - windowBytes);
                    }
                    if (!isHead && grown > 0 && tryChargeAhead(grown, grown) < 0) {
                        owners.remove(leaseOwners);
                        if (mustReleasePages(driver, false)) {
                            return PUBLISH_HOLDS_PAGES;
                        }
                        addWaiter(driver, ordinal, WAIT_AHEAD, grown, driver.takeCapacityWake());
                        return PUBLISH_DEFERRED;
                    }
                    final long enough = driver.getEnoughRows();
                    final boolean willPark = enough > 0 && slot.rows + lease.getView().getRowCount() >= enough;
                    if (willPark && driver.hasPages()) {
                        if (!isHead && grown > 0) {
                            changeAhead(-grown);
                        }
                        owners.remove(leaseOwners);
                        return PUBLISH_HOLDS_PAGES;
                    }
                    driver.takeCapacityWake();
                    slot.reserved -= reserved;
                    if (returned > 0) {
                        changeAhead(-returned);
                    }
                    slot.add(lease);
                    slot.bytes += bytes;
                    observeRetained();
                    if (willPark) {
                        if (isHead) {
                            pageEvictor.park(driver, true, false, false);
                            headWaiters.add(driver);
                        } else {
                            addPublishedEnoughWaiter(driver, ordinal);
                        }
                        return PUBLISH_PARKED;
                    }
                    return isHead ? PUBLISH_ACCEPTED_HEAD : PUBLISH_ACCEPTED;
                } finally {
                    // the share a window left of its reservation goes back, see admit
                    released = exitReleasing();
                }
            }
        } finally {
            wakeCapacityWaiters(released);
        }
    }

    /**
     * Lets go of what the gather still holds after its drivers have stopped: the lease the consumer took.
     */
    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        QueryBudget released = null;
        QueryBudget budgetToUnregister = null;
        try {
            synchronized (this) {
                try {
                    if (taken != null) {
                        remove(taken);
                        taken = null;
                    }
                    for (int i = 0; i < slotCount; i++) {
                        assert slots.getQuick(i).size() == 0;
                        returnReservation(nextOrdinal + i);
                    }
                    assert aheadBytes == 0 && aheadPageBytes == 0 && owners.getTotalCapacity() == 0 : "gather released with storage [ahead=" + aheadBytes +
                            ", pages=" + aheadPageBytes + ", retained=" + owners.getTotalCapacity() + ']';
                    owners.clear();
                    pageEvictor.clear();
                    budgetToUnregister = aheadAccount.getBudget();
                    if (budgetToUnregister != null) {
                        budgetToUnregister.cancelCapacityWait(this);
                    }
                } finally {
                    released = exitReleasing();
                }
            }
            if (budgetToUnregister != null) {
                budgetToUnregister.unregister(aheadAccount);
            }
        } finally {
            wakeCapacityWaiters(released);
        }
        return parallelEncode.release(leaseDrainer.returnReleased(failure, true));
    }

    /**
     * Releases what the gather holds. A driver that still runs finds its output refused.
     */
    @Override
    public void stop() {
        parallelEncode.disable();
        QueryBudget released = null;
        try {
            synchronized (this) {
                try {
                    isStopped = true;
                    for (int i = 0; i < slotCount; i++) {
                        final Slot slot = slots.getQuick(i);
                        while (slot.size() > 0) {
                            remove(slot.poll());
                        }
                    }
                    for (int i = 0; i < slotCount; i++) {
                        returnReservation(nextOrdinal + i);
                    }
                    truncateWaiters(0);
                    headWaiters.clear();
                    pageEvictor.clear();
                    final QueryBudget budget = aheadAccount.getBudget();
                    if (budget != null) {
                        budget.cancelCapacityWait(this);
                    }
                } finally {
                    released = exitReleasing();
                }
            }
        } finally {
            wakeCapacityWaiters(released);
        }
        CairoException.rethrowCleanupFailure(leaseDrainer.returnReleased(null, false));
    }

    /**
     * Releases the lease the previous call returned, then reads the head morsel. A failed morsel
     * raises its error, rebuilt on the consumer's thread, once the consumer reaches it.
     */
    @Override
    public @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        final int result;
        boolean isDraining = false;
        try {
            QueryBudget released = null;
            try {
                synchronized (this) {
                    try {
                        result = take0(wakeups, scheduler.end());
                    } finally {
                        isDraining = leaseDrainer.tryBeginDrain();
                        released = exitReleasing();
                    }
                }
            } finally {
                wakeCapacityWaiters(released);
            }
        } finally {
            if (isDraining) {
                CairoException.rethrowCleanupFailure(leaseDrainer.drainOwned(null));
            }
        }
        isEnded = result == TAKE_END;
        return result == TAKE_READY ? taken : null;
    }

    int driverCount() {
        return driverCount;
    }

    synchronized void reset(@Nullable MemoryTracker tracker, @Nullable IntConsumer gatherWaitObserver, @Nullable PlanAnalysis metrics) {
        assert aheadAccount.getBudget() == null && taken == null && owners.getTotalCapacity() == 0 && aheadBytes == 0 && aheadPageBytes == 0;
        this.claimWindow = window;
        this.gatherWaitObserver = gatherWaitObserver;
        this.metrics = metrics;
        observedRetainedBytes = 0;
        peakRetainedBytes = 0;
        isEnded = false;
        isStopped = false;
        leaseDrainer.reset();
        for (int i = 0; i < slotCount; i++) {
            slots.getQuick(i).clear();
        }
        owners.clear();
        maxMorselBytes = 0;
        lastPageBytes = 0;
        isFull = false;
        unitBytes = 0;
        nextOrdinal = 0;
        waitedOrdinal = -1;
        truncateWaiters(0);
        headWaiters.clear();
        pageEvictor.clear();
        parallelEncode.reset(tracker, driverCount);
        if (tracker != null && tracker.hasLimit()) {
            tracker.getBudget().register(aheadAccount);
        }
    }

    /**
     * The capacity the slot charges ahead of the head: the storage its leases hold and the storage its morsel reserved
     * and has not published yet.
     */
    private static long contribution(Slot slot) {
        return slot.bytes + slot.reserved;
    }

    private void drainHeadWaiterList(ObjList<BatchDriver> wakeups) {
        for (int i = 0, n = headWaiters.size(); i < n; i++) {
            final BatchDriver driver = headWaiters.getQuick(i);
            pageEvictor.markUnparked(driver.getDriverIndex());
            wakeups.add(driver);
        }
        headWaiters.clear();
    }

    private static void wakeCapacityWaiters(@Nullable QueryBudget budget) {
        if (budget != null) {
            budget.wakeCapacityWaiters();
        }
    }

    /**
     * Parks {@code driver}, the producer of morsel {@code ordinal} ahead of the head, which waits for {@code kind}, of
     * {@code bytes} bytes, see {@link #onCapacityReleased}, after a release of capacity woke it for nothing when
     * {@code isWoken}.
     */
    private void addWaiter(BatchDriver driver, int ordinal, int kind, long bytes, boolean isWoken) {
        if (isWoken && metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.FUTILE_WAKES, 1);
        }
        final boolean isKeepingPagesAllowed = kind == WAIT_AHEAD || kind == WAIT_HEAD;
        pageEvictor.park(driver, false, isKeepingPagesAllowed, false);
        if (!isKeepingPagesAllowed) {
            hasDecodeWaiters = true;
        }
        // Keep waiters ordered by ascending morsel ordinal so a future large morsel cannot HOL-block an earlier morsel.
        int pos = waiters.size();
        waiters.add(driver);
        waitOrdinals.add(ordinal);
        waitKinds.add(kind);
        waitBytes.add(bytes);
        while (pos > 0 && waitOrdinals.getQuick(pos - 1) > ordinal) {
            waiters.setQuick(pos, waiters.getQuick(pos - 1));
            waitOrdinals.setQuick(pos, waitOrdinals.getQuick(pos - 1));
            waitKinds.setQuick(pos, waitKinds.getQuick(pos - 1));
            waitBytes.setQuick(pos, waitBytes.getQuick(pos - 1));
            pos--;
        }
        waiters.setQuick(pos, driver);
        waitOrdinals.setQuick(pos, ordinal);
        waitKinds.setQuick(pos, kind);
        waitBytes.setQuick(pos, bytes);
        observeWait();
    }

    /**
     * Parks {@code driver}, the producer of non-head morsel {@code ordinal}, after publishing a lease that brought
     * its slot to at least {@code enoughRows} rows. Stays parked without keeping decode pages until the head reaches
     * {@code ordinal} and the consumer drains below {@code enoughRows}.
     */
    private void addPublishedEnoughWaiter(BatchDriver driver, int ordinal) {
        pageEvictor.park(driver, true, false, false);
        int pos = waiters.size();
        waiters.add(driver);
        waitOrdinals.add(ordinal);
        waitKinds.add(WAIT_ENOUGH);
        waitBytes.add(0);
        while (pos > 0 && waitOrdinals.getQuick(pos - 1) > ordinal) {
            waiters.setQuick(pos, waiters.getQuick(pos - 1));
            waitOrdinals.setQuick(pos, waitOrdinals.getQuick(pos - 1));
            waitKinds.setQuick(pos, waitKinds.getQuick(pos - 1));
            waitBytes.setQuick(pos, waitBytes.getQuick(pos - 1));
            pos--;
        }
        waiters.setQuick(pos, driver);
        waitOrdinals.setQuick(pos, ordinal);
        waitKinds.setQuick(pos, WAIT_ENOUGH);
        waitBytes.setQuick(pos, 0);
        observeWait();
    }

    /**
     * Wakes into {@code wakeups} the producers whose morsels the head reached, and, without a memory limit, those that
     * wait for capacity ahead of the head, which the gather allows them itself: an advance of the head frees it.
     * A {@link #WAIT_ENOUGH} producer promoted to head while its slot (plus any currently borrowed head lease) still
     * holds at least {@code enoughRows} rows transfers to {@link #headWaiters} instead of waking prematurely.
     */
    private void drainHeadWaiters(ObjList<BatchDriver> wakeups) {
        final int n = waiters.size();
        if (n == 0) {
            return;
        }
        final boolean hadDecodeWaiters = hasDecodeWaiters;
        boolean hasCapacityWaiter = false;
        int kept = 0;
        for (int i = 0; i < n; i++) {
            final int kind = waitKinds.getQuick(i);
            if (waitOrdinals.getQuick(i) <= nextOrdinal) {
                final BatchDriver driver = waiters.getQuick(i);
                final long headRows = slot(nextOrdinal).rows
                        + (taken != null && taken.getOrdinal() == nextOrdinal ? taken.getView().getRowCount() : 0);
                if (kind == WAIT_ENOUGH && headRows >= driver.getEnoughRows()) {
                    headWaiters.add(driver);
                } else {
                    pageEvictor.markUnparked(driver.getDriverIndex());
                    wakeups.add(driver);
                }
            } else if (aheadAccount.getBudget() == null && kind == WAIT_AHEAD) {
                final BatchDriver driver = waiters.getQuick(i);
                pageEvictor.markUnparked(driver.getDriverIndex());
                wakeups.add(driver);
            } else {
                hasCapacityWaiter |= kind != WAIT_HEAD && kind != WAIT_ENOUGH;
                moveWaiter(i, kept++);
            }
        }
        truncateWaiters(kept);
        final QueryBudget budget = aheadAccount.getBudget();
        if (budget != null) {
            if (!hasCapacityWaiter) {
                budget.cancelCapacityWait(this);
            } else if (hadDecodeWaiters && !hasDecodeWaiters) {
                budget.cancelDecodeCapacityWait(this);
            }
        }
    }

    private void moveWaiter(int from, int to) {
        if (from != to) {
            waiters.setQuick(to, waiters.getQuick(from));
            waitOrdinals.setQuick(to, waitOrdinals.getQuick(from));
            waitKinds.setQuick(to, waitKinds.getQuick(from));
            waitBytes.setQuick(to, waitBytes.getQuick(from));
        }
    }

    private void truncateWaiters(int size) {
        waiters.setPos(size);
        waitOrdinals.setPos(size);
        waitKinds.setPos(size);
        waitBytes.setPos(size);
        boolean decode = false;
        for (int i = 0; i < size; i++) {
            final int kind = waitKinds.getQuick(i);
            if (kind == WAIT_PAGES || kind == WAIT_UNMEASURED_PAGES) {
                decode = true;
                break;
            }
        }
        hasDecodeWaiters = decode;
    }

    /**
     * Admits the next unit of morsel {@code ordinal}, the morsel itself or a decode window of it, before its driver
     * produces it, and returns the bytes it may take: {@code most} at the head, which needs no admission, and between
     * {@code least} and {@code most} ahead of it, within the capacity for running ahead and leaving the query's memory
     * room for the head's next unit. The reservation replaces what the morsel's previous unit left unpublished. A unit
     * without a bound, 0, reserves the storage the largest completed morsel held. A driver granted nothing parks,
     * keeping its morsel, until the head advances or an exchange of the query releases capacity ahead of its head, and
     * the call returns -1. The window {@code source} reads ahead keeps its share of the reservation, its byte limit,
     * beside the unit, see {@link DriverSource#aheadWindowBytes}: no lease brought its storage to the slot yet.
     */
    private long admit(int ordinal, BatchDriver driver, long least, long most, @Nullable DriverSource source) {
        QueryBudget released = null;
        try {
            synchronized (this) {
                try {
                    unitBytes = Math.max(unitBytes, most);
                    if (isStopped || ordinal == nextOrdinal) {
                        driver.takeCapacityWake();
                        return most;
                    }
                    final Slot slot = slot(ordinal);
                    final long held = source != null ? source.aheadWindowBytes() : 0;
                    final boolean isBounded = most > 0;
                    final long wanted = held + (isBounded ? most : maxMorselBytes);
                    final long reserved = slot.reserved;
                    if (wanted <= reserved) {
                        driver.takeCapacityWake();
                        changeAhead(wanted - reserved);
                        slot.reserved = wanted;
                        return most;
                    }
                    final long leastExtra = Math.max(0, (isBounded ? held + least : wanted) - reserved);
                    final long extra = tryChargeAhead(leastExtra, wanted - reserved);
                    if (extra < 0) {
                        if (mustReleasePages(driver, false)) {
                            return ADMIT_RESULT_HOLDS_PAGES;
                        }
                        addWaiter(driver, ordinal, WAIT_AHEAD, leastExtra, driver.takeCapacityWake());
                        return ADMIT_RESULT_PARKED;
                    }
                    driver.takeCapacityWake();
                    slot.reserved = reserved + extra;
                    return isBounded ? slot.reserved - held : most;
                } finally {
                    released = exitReleasing();
                }
            }
        } finally {
            wakeCapacityWaiters(released);
        }
    }

    /**
     * Whether {@code driver} must release its held decode pages before parking in this gather. Lookup frames always
     * release before parking; in a multi-segment query every driver (including head) releases all decode pages before
     * parking so another segment cannot deadlock waiting on {@code decodePageBytes}; in a single-segment query the head
     * keeps its scan {@code DecodeProgress} while its own head slot pins those shared pages, and non-head drivers
     * release when their pages no longer fit the decode share.
     */
    private boolean mustReleasePages(BatchDriver driver, boolean isHead) {
        if (driver.hasFramePages()) {
            return true;
        }
        if (!driver.hasPages()) {
            return false;
        }
        final QueryBudget budget = aheadAccount.getBudget();
        if (budget == null) {
            return false;
        }
        if (budget.hasOtherDecodeDrivers(driver.getSegment())) {
            return true;
        }
        if (isHead) {
            return false;
        }
        return budget.hasDecodePageWaiters() || !budget.canKeepDecodePages(driver.getPageAccount(), false, false);
    }

    /**
     * Moves the head past a drained morsel. The new head leaves the capacity for running ahead, also when it lies at or
     * past the end, as a morsel claimed before a stop moved the end does.
     */
    private void advance() {
        final Slot retired = slot(nextOrdinal);
        final int retiredOrdinal = nextOrdinal;
        nextOrdinal++;
        final Slot head = slot(nextOrdinal);
        changeAhead(-contribution(head));
        changeAheadPages(-head.pageBytes);
        // storage that later batches of other morsels still read moves to the new head
        final long moved = retired.bytes == 0 && !owners.hasZeroCapacity() ? 0 : owners.moveTag(retiredOrdinal, nextOrdinal);
        head.bytes += moved;
        retired.bytes -= moved;
        final long movedPages = owners.moveTag(~retiredOrdinal, ~nextOrdinal);
        if (head.isComplete) {
            head.pageBytes += movedPages;
        }
        retired.pageBytes -= movedPages;
        retired.clear();
    }

    private void changeAhead(long delta) {
        aheadBytes += delta;
        updateFull();
        changeBudget(delta);
    }

    private void changeAheadPages(long delta) {
        aheadPageBytes += delta;
        updateFull();
        changeBudget(delta);
    }

    private void changeBudget(long delta) {
        final QueryBudget budget = aheadAccount.getBudget();
        if (budget != null && delta != 0 && budget.changeGatherAhead(aheadAccount, delta)) {
            releasedAheadBudget = budget;
        }
    }

    /**
     * Changes the storage of morsel {@code ordinal} by {@code delta} bytes, and the pages of the file that it alone keeps by
     * {@code pageDelta}.
     */
    private void changeSlotBytes(int ordinal, long delta, long pageDelta) {
        final Slot slot = slot(ordinal);
        final long before = contribution(slot);
        slot.bytes += delta;
        slot.pageBytes += pageDelta;
        if (ordinal != nextOrdinal) {
            changeAhead(contribution(slot) - before);
            changeAheadPages(pageDelta);
        }
    }

    /**
     * Completes {@code slot}, that of morsel {@code ordinal}, whose driver let go of the pages of the file: the batches of
     * the morsel alone keep them from now on.
     */
    private void completeSlot(Slot slot, int ordinal) {
        slot.isComplete = true;
        final long pageBytes = owners.getHeldBytes(ordinal);
        if (pageBytes > 0) {
            lastPageBytes = pageBytes;
            changeSlotBytes(ordinal, 0, pageBytes);
        }
    }

    /**
     * Returns the budget whose waiting exchanges the caller wakes once it left the monitor, after the hold released
     * capacity ahead of the head, or null.
     */
    private @Nullable QueryBudget exitReleasing() {
        final QueryBudget released = releasedAheadBudget;
        releasedAheadBudget = null;
        return released;
    }

    private void observeRetained() {
        final PlanAnalysis m = metrics;
        if (m == null) {
            return;
        }
        final long retained = owners.getTotalCapacity();
        final long delta = retained - observedRetainedBytes;
        if (delta != 0) {
            observedRetainedBytes = retained;
            m.addMetric(PlanAnalysis.Metric.RETAINED_BYTES, delta);
            if (retained > peakRetainedBytes) {
                m.addMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES, retained - peakRetainedBytes);
                peakRetainedBytes = retained;
            }
        }
    }

    /**
     * Tells the test hook, if any, how many drivers wait in the gather now that one more does.
     */
    private void observeWait() {
        final IntConsumer observer = gatherWaitObserver;
        if (observer != null) {
            observer.accept(waiters.size() + headWaiters.size());
        }
    }

    /**
     * Counts a wait of the consumer for the head morsel while output of a later morsel is ready, once per head.
     */
    private void observeHeadWait(int end) {
        if (waitedOrdinal == nextOrdinal) {
            return;
        }
        for (int ordinal = nextOrdinal + 1, hi = Math.min(end, nextOrdinal + claimWindow); ordinal < hi; ordinal++) {
            final Slot slot = slot(ordinal);
            if (slot.size() > 0 || slot.isComplete) {
                waitedOrdinal = nextOrdinal;
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.HEAD_WAITS, 1);
                }
                return;
            }
        }
    }

    private void remove(BatchLease lease) {
        unaccount(lease);
        leaseDrainer.add(lease);
    }

    private void returnReservation(int ordinal) {
        final Slot slot = slot(ordinal);
        if (slot.reserved > 0) {
            final long before = contribution(slot);
            slot.reserved = 0;
            if (ordinal != nextOrdinal) {
                changeAhead(contribution(slot) - before);
            }
        }
    }

    private Slot slot(int ordinal) {
        return slots.getQuick(ordinal & slotMask);
    }

    private long slotByteLimit() {
        final QueryBudget budget = aheadAccount.getBudget();
        if (budget == null) {
            return DEFAULT_SLOT_BYTE_LIMIT;
        }
        final long gatherLimit = budget.getGatherByteLimit();
        if (gatherLimit == 0) {
            return DEFAULT_SLOT_BYTE_LIMIT;
        }
        return Math.min(DEFAULT_SLOT_BYTE_LIMIT, Math.max(1L, gatherLimit / (driverCount + 1L)));
    }

    private int take0(ObjList<BatchDriver> wakeups, int end) {
        final boolean isReleased = taken != null;
        boolean isAdvanced = false;
        try {
            if (taken != null) {
                remove(taken);
                taken = null;
            }
            while (nextOrdinal < end) {
                final Slot slot = slot(nextOrdinal);
                if (slot.size() > 0) {
                    taken = slot.poll();
                    return TAKE_READY;
                }
                if (!slot.isComplete) {
                    observeHeadWait(end);
                    return TAKE_PENDING;
                }
                if (slot.error.hasError()) {
                    throw slot.error.buildException();
                }
                advance();
                isAdvanced = true;
            }
            return TAKE_END;
        } finally {
            if (isAdvanced || isReleased) {
                drainHeadWaiterList(wakeups);
            }
            if (isAdvanced) {
                drainHeadWaiters(wakeups);
            }
        }
    }

    /**
     * Charges between {@code least} and {@code most} bytes ahead of the head and returns the bytes charged, or -1 when
     * less than {@code least} is free: within the query's shared capacity when it has a memory limit, leaving its
     * memory room for the head's next unit, and within the gather's own allowance otherwise.
     */
    private long tryChargeAhead(long least, long most) {
        final long charged;
        final QueryBudget budget = aheadAccount.getBudget();
        if (budget != null) {
            charged = budget.reserveGatherAhead(aheadAccount, least, most, unitBytes > 0 ? unitBytes : maxMorselBytes, this);
            if (charged < 0) {
                return -1;
            }
        } else {
            charged = Math.min(most, slotByteLimit() * driverCount - aheadBytes - aheadPageBytes);
            if (charged < least) {
                return -1;
            }
        }
        aheadBytes += charged;
        updateFull();
        return charged;
    }

    /**
     * Counts one lease fewer that reads each owner of {@code lease}; the last one takes an owner's capacity off the
     * slot charged for it, which is charged for the pages of the file once it is complete.
     */
    private void unaccount(BatchLease lease) {
        final LongList freed = owners.remove(lease.getStorageOwners());
        for (int i = 0, n = freed.size(); i < n; i += 2) {
            final int tag = (int) freed.getQuick(i);
            final long bytes = freed.getQuick(i + 1);
            if (tag >= 0) {
                changeSlotBytes(tag, -bytes, 0);
            } else if (slot(~tag).isComplete) {
                changeSlotBytes(~tag, 0, -bytes);
            }
        }
        observeRetained();
    }

    private void updateFull() {
        isFull = aheadPageBytes > 0 && aheadBytes + aheadPageBytes + lastPageBytes > slotByteLimit() * driverCount;
    }

    /**
     * The leases of a morsel that the consumer has not taken, at most {@link #MAX_SLOT_LEASES}, see
     * {@link OrderedGather#publish}, in a ring that a morsel's batches pass through however many it publishes, and the
     * capacity charged to the morsel: that of its storage and, once it is complete, that of the pages of the file.
     */
    private static final class Slot {
        private final AsyncQueryErrorState error = new AsyncQueryErrorState("unexpected filter error");
        private final ObjList<BatchLease> leases = new ObjList<>(MAX_SLOT_LEASES);
        private long bytes;
        private int head;
        private boolean isComplete;
        // the pages of the file that the batches of a complete morsel keep
        private long pageBytes;
        private long reserved;
        private long rows;
        private int size;

        Slot() {
            leases.setPos(MAX_SLOT_LEASES);
        }

        void add(BatchLease lease) {
            assert size < MAX_SLOT_LEASES;
            leases.setQuick((head + size++) & (MAX_SLOT_LEASES - 1), lease);
            rows += lease.getView().getRowCount();
        }

        void clear() {
            assert size == 0 && bytes == 0 && pageBytes == 0 && reserved == 0 && rows == 0 : "slot retired with storage [bytes=" + bytes + ", pages=" + pageBytes +
                    ", reserved=" + reserved + ", rows=" + rows + ']';
            head = 0;
            if (error.hasError()) {
                error.clear();
            }
            isComplete = false;
        }

        BatchLease poll() {
            final BatchLease lease = leases.getQuick(head);
            leases.setQuick(head, null);
            head = (head + 1) & (MAX_SLOT_LEASES - 1);
            size--;
            rows -= lease.getView().getRowCount();
            return lease;
        }

        int size() {
            return size;
        }
    }
}
