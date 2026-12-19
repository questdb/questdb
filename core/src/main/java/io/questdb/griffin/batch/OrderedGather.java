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
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.NanosecondClock;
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
final class OrderedGather implements SegmentDelivery, QueryBudget.CapacityWaiter {
    static final long DEFAULT_SLOT_BYTE_LIMIT = 16 * 1024 * 1024;
    // the gather times its monitor only for the evidence that tests read, which run with assertions on, so a hold costs
    // no clock reads otherwise, see ExchangeEvidence#getLockHoldNanos
    private static final boolean IS_LOCK_TIMED = OrderedGather.class.desiredAssertionStatus();
    private static final int MAX_SLOT_LEASES = 64;
    private static final int MIN_MORSEL_ROWS = 10_000;
    private static final int TAKE_END = 2;
    private static final int TAKE_PENDING = 1;
    private static final int TAKE_READY = 0;
    // a producer that waits for capacity ahead of the head, for pages it measured, for pages it has not measured, which
    // another lookup's measure may let it take, or for its morsel to become the head
    private static final int WAIT_AHEAD = 0;
    private static final int WAIT_HEAD = 3;
    private static final int WAIT_PAGES = 1;
    private static final int WAIT_UNMEASURED_PAGES = 2;
    private final NanosecondClock clock;
    private final int driverCount;
    private final ExchangeEvidence evidence = new ExchangeEvidence();
    // the gather's account of the capacity ahead of its head in the budget of its query under a memory limit
    private final QueryBudget.Handle aheadAccount = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
    private final ObjList<BatchDriver> headWaiters = new ObjList<>();
    private final long ownedRowBytes;
    // the distinct owners of the storage the queued and borrowed leases read, each tagged with the ordinal of the slot
    // charged for its capacity
    private final OwnerTally owners = new OwnerTally();
    // leases that left the gather under its lock, returned to their drivers after unlocking
    private final ObjList<BatchLease> released = new ObjList<>();
    private final MorselScheduler scheduler;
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
    private final int window;
    // the capacity charged to the slots ahead of the head, their reservations included
    private long aheadBytes;
    // the test hook of the execution's engine told of each driver that parks in the gather, see BatchTestHooks
    private @Nullable IntConsumer gatherWaitObserver;
    // whether the last take found every morsel delivered
    private boolean isEnded;
    private boolean isStopped;
    private long lockAcquired;
    // the most storage a completed morsel held, which a morsel ahead of the head reserves and the head keeps free
    private long maxMorselBytes;
    private int nextOrdinal;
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
    OrderedGather(MorselScheduler scheduler, boolean scan, int driverCount, long ownedRowBytes, NanosecondClock clock) {
        this.scheduler = scheduler;
        this.driverCount = driverCount;
        this.ownedRowBytes = ownedRowBytes;
        this.clock = clock;
        this.window = Math.min((scan ? 4 : 2) * driverCount, 256);
        this.slots = new ObjList<>(window);
        for (int i = 0; i < window; i++) {
            slots.add(new Slot());
        }
    }

    /**
     * Admits the morsel within the capacity for running ahead: the storage its operators write for its rows.
     */
    @Override
    public boolean admitMorsel(int ordinal, BatchDriver driver, int rows) {
        final long bytes = rows * ownedRowBytes;
        return admit(ordinal, driver, bytes, bytes, null) >= 0;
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
        final long requested = lockRequested();
        synchronized (this) {
            enter(requested);
            try {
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
            } finally {
                exit();
            }
        }
    }

    /**
     * Admits the window within the capacity for running ahead, at least a batch of its rows: the storage it decodes
     * and its operators write for its rows. A window ahead of the head that gets less than all of it is shortened.
     */
    @Override
    public boolean admitWindow(int ordinal, BatchDriver driver, DriverSource source, int windowRows) {
        final long rowBytes = source.windowRowBytes() + ownedRowBytes;
        final int leastRows = Math.min(windowRows, source.getBatchRows());
        final long granted = admit(ordinal, driver, leastRows * rowBytes, windowRows * rowBytes, source);
        if (granted < 0) {
            return false;
        }
        source.limitWindow((int) Math.min(windowRows, granted / rowBytes));
        return true;
    }

    @Override
    public int claimWindow() {
        return window;
    }

    /**
     * Completes morsel {@code ordinal} after its producer has ended it, and returns whether it is the head.
     */
    @Override
    public boolean complete(int ordinal) {
        final Slot slot = slot(ordinal);
        final long requested = lockRequested();
        QueryBudget released = null;
        try {
            synchronized (this) {
                enter(requested);
                try {
                    returnReservation(ordinal);
                    maxMorselBytes = Math.max(maxMorselBytes, slot.bytes);
                    slot.isComplete = true;
                    return ordinal == nextOrdinal;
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
        return slotByteLimit() / 2;
    }

    @Override
    public void fail(int ordinal, Throwable error) {
        final long requested = lockRequested();
        QueryBudget released = null;
        try {
            synchronized (this) {
                enter(requested);
                try {
                    if (!isStopped) {
                        returnReservation(ordinal);
                        final Slot slot = slot(ordinal);
                        slot.error.setError(error);
                        slot.isComplete = true;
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

    /**
     * Lets {@code driver}, the driver of morsel {@code ordinal}, read the frames it kept, the decompressed pages it holds
     * with {@code decoded} bytes of frames, see {@link QueryBudget#keepDecodePages}: the driver of the head always may,
     * a driver ahead of it within the share of the pages.
     */
    @Override
    public boolean keepPages(int ordinal, BatchDriver driver, long decoded) {
        final long requested = lockRequested();
        synchronized (this) {
            enter(requested);
            try {
                final QueryBudget budget = aheadAccount.getBudget();
                assert budget != null;
                return budget.keepDecodePages(driver.getPageAccount(), decoded, isStopped || ordinal == nextOrdinal, false);
            } finally {
                exit();
            }
        }
    }

    @Override
    public int morselRowLimit() {
        if (ownedRowBytes == 0) {
            return TableScan.MORSEL_ROW_LIMIT;
        }
        final long rows = slotByteLimit() / ownedRowBytes;
        final int batchRows = BatchRuntime.BATCH_ROW_COUNT;
        return (int) Math.min(TableScan.MORSEL_ROW_LIMIT, Math.max(MIN_MORSEL_ROWS, rows / batchRows * batchRows));
    }

    /**
     * Wakes the producers waiting for capacity ahead of the head or for decompressed pages in FIFO order while
     * capacity fits. Returns whether any producer still waits for future capacity releases.
     */
    @Override
    public boolean onCapacityReleased() {
        boolean isWaitingForCapacity = false;
        final long requested = lockRequested();
        synchronized (this) {
            enter(requested);
            try {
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
                        driver.markCapacityWake();
                        capacityWakeups.add(driver.captureTask());
                        evidence.addAheadWake();
                    } else {
                        isWaitingForCapacity |= kind != WAIT_HEAD;
                        moveWaiter(i, kept++);
                    }
                }
                truncateWaiters(kept);
            } finally {
                exit();
            }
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
        final long requested = lockRequested();
        QueryBudget released = null;
        try {
            synchronized (this) {
                enter(requested);
                try {
                    if (isStopped) {
                        return PUBLISH_STOPPED;
                    }
                    final int ordinal = lease.getOrdinal();
                    final Slot slot = slot(ordinal);
                    final boolean isHead = ordinal == nextOrdinal;
                    final long bytes = unheldBytes(lease);
                    // a lease that adds no storage to a slot that is not empty only counts against the slot's lease
                    // limit
                    final boolean isWoken = lease.getOwner().takeCapacityWake();
                    if (slot.size() > 0 && (bytes > 0 && slot.bytes + bytes > slotByteLimit() || slot.size() == MAX_SLOT_LEASES)) {
                        // a slot ahead of the head drains once it is the head
                        if (isHead) {
                            lease.getOwner().park();
                            headWaiters.add(lease.getOwner());
                            observeWait();
                        } else {
                            addWaiter(lease.getOwner(), ordinal, WAIT_HEAD, 0, false);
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
                        final DriverSource source = lease.getOwner().getSource();
                        final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
                        long windowBytes = 0;
                        long shares = 0;
                        for (int i = 0, n = leaseOwners.size(); i < n; i++) {
                            final BufferOwner owner = leaseOwners.getQuick(i);
                            final long share = owners.isCounted(owner) ? 0 : source.windowByteLimit(owner);
                            if (share > 0) {
                                windowBytes += owner.getCapacity();
                                shares += share;
                            }
                        }
                        shares = Math.min(shares, slot.reserved);
                        final long otherReserved = Math.min(bytes - windowBytes, slot.reserved - shares);
                        reserved = shares + otherReserved;
                        grown = Math.max(0, windowBytes - shares) + bytes - windowBytes - otherReserved;
                        returned = Math.max(0, shares - windowBytes);
                    }
                    if (!isHead && grown > 0 && tryChargeAhead(grown, grown) < 0) {
                        addWaiter(lease.getOwner(), ordinal, WAIT_AHEAD, grown, isWoken);
                        return PUBLISH_DEFERRED;
                    }
                    slot.reserved -= reserved;
                    if (returned > 0) {
                        changeAhead(-returned);
                    }
                    slot.add(lease);
                    account(lease, ordinal);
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

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        final long requested = lockRequested();
        synchronized (this) {
            enter(requested);
            try {
                sink.add(evidence);
            } finally {
                exit();
            }
        }
    }

    /**
     * Lets go of what the gather still holds after its drivers have stopped: the lease the consumer took.
     */
    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        final long requested = lockRequested();
        QueryBudget released = null;
        try {
            synchronized (this) {
                enter(requested);
                try {
                    if (taken != null) {
                        remove(taken);
                        taken = null;
                    }
                    for (int i = 0; i < window; i++) {
                        assert slots.getQuick(i).size() == 0;
                        returnReservation(nextOrdinal + i);
                    }
                    assert aheadBytes == 0 && owners.capacity() == 0 : "gather released with storage [ahead=" + aheadBytes + ", retained=" + owners.capacity() + ']';
                    final QueryBudget budget = aheadAccount.getBudget();
                    if (budget != null) {
                        budget.cancelCapacityWait(this);
                        budget.unregister(aheadAccount);
                    }
                } finally {
                    released = exitReleasing();
                }
            }
        } finally {
            wakeCapacityWaiters(released);
        }
        return returnReleased(failure);
    }

    /**
     * Releases what the gather holds. A driver that still runs finds its output refused.
     */
    @Override
    public void stop() {
        final long requested = lockRequested();
        QueryBudget released = null;
        try {
            synchronized (this) {
                enter(requested);
                try {
                    isStopped = true;
                    for (int i = 0; i < window; i++) {
                        final Slot slot = slots.getQuick(i);
                        while (slot.size() > 0) {
                            remove(slot.poll());
                        }
                    }
                    for (int i = 0; i < window; i++) {
                        returnReservation(nextOrdinal + i);
                    }
                    truncateWaiters(0);
                    headWaiters.clear();
                } finally {
                    released = exitReleasing();
                }
            }
        } finally {
            wakeCapacityWaiters(released);
        }
        CairoException.rethrowCleanupFailure(returnReleased(null));
    }

    /**
     * Releases the lease the previous call returned, then reads the head morsel. A failed morsel
     * raises its error, rebuilt on the consumer's thread, once the consumer reaches it.
     */
    @Override
    public @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        return take(wakeups, -1);
    }

    @Nullable BatchLease takeBuffered(ObjList<BatchDriver> wakeups, int ordinal) {
        assert ordinal >= 0;
        return take(wakeups, ordinal);
    }

    private @Nullable BatchLease take(ObjList<BatchDriver> wakeups, int onlyOrdinal) {
        final int result;
        try {
            final long requested = lockRequested();
            QueryBudget released = null;
            try {
                synchronized (this) {
                    enter(requested);
                    try {
                        if (onlyOrdinal >= 0 && (nextOrdinal != onlyOrdinal || slot(onlyOrdinal).size() == 0)) {
                            return null;
                        }
                        result = take0(wakeups, scheduler.end());
                    } finally {
                        released = exitReleasing();
                    }
                }
            } finally {
                wakeCapacityWaiters(released);
            }
        } finally {
            CairoException.rethrowCleanupFailure(returnReleased(null));
        }
        isEnded = result == TAKE_END;
        return result == TAKE_READY ? taken : null;
    }

    int driverCount() {
        return driverCount;
    }

    synchronized void reset(@Nullable MemoryTracker tracker, @Nullable IntConsumer gatherWaitObserver) {
        assert aheadAccount.getBudget() == null && taken == null && owners.capacity() == 0 && aheadBytes == 0;
        this.gatherWaitObserver = gatherWaitObserver;
        isEnded = false;
        isStopped = false;
        for (int i = 0; i < window; i++) {
            slots.getQuick(i).clear();
        }
        owners.clear();
        evidence.clear();
        maxMorselBytes = 0;
        unitBytes = 0;
        nextOrdinal = 0;
        waitedOrdinal = -1;
        truncateWaiters(0);
        headWaiters.clear();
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

    private static void drainWaiters(ObjList<BatchDriver> list, ObjList<BatchDriver> wakeups) {
        wakeups.addAll(list);
        list.clear();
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
        if (isWoken) {
            evidence.addFutileWake();
        }
        driver.park();
        waiters.add(driver);
        waitOrdinals.add(ordinal);
        waitKinds.add(kind);
        waitBytes.add(bytes);
        observeWait();
    }

    /**
     * Wakes into {@code wakeups} the producers whose morsels the head reached, and, without a memory limit, those that
     * wait for capacity ahead of the head, which the gather allows them itself: an advance of the head frees it.
     */
    private void drainHeadWaiters(ObjList<BatchDriver> wakeups) {
        int kept = 0;
        for (int i = 0, n = waiters.size(); i < n; i++) {
            if (waitOrdinals.getQuick(i) <= nextOrdinal || aheadAccount.getBudget() == null && waitKinds.getQuick(i) == WAIT_AHEAD) {
                wakeups.add(waiters.getQuick(i));
            } else {
                moveWaiter(i, kept++);
            }
        }
        truncateWaiters(kept);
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
    }

    /**
     * Charges the owners of {@code lease} that no other queued or borrowed lease reads to the slot of {@code ordinal}.
     * The caller has admitted what that adds ahead of the head.
     */
    private void account(BatchLease lease, int ordinal) {
        final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
        for (int i = 0, n = leaseOwners.size(); i < n; i++) {
            final int entry = owners.add(leaseOwners.getQuick(i), ordinal);
            if (entry >= 0) {
                slot(ordinal).bytes += owners.capacityOf(entry);
                evidence.observeRetained(owners.capacity());
            }
        }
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
        final long requested = lockRequested();
        QueryBudget released = null;
        try {
            synchronized (this) {
                enter(requested);
                try {
                    unitBytes = Math.max(unitBytes, most);
                    final boolean isWoken = driver.takeCapacityWake();
                    if (isStopped || ordinal == nextOrdinal) {
                        return most;
                    }
                    final Slot slot = slot(ordinal);
                    final long held = source != null ? source.aheadWindowBytes() : 0;
                    final boolean isBounded = most > 0;
                    final long wanted = held + (isBounded ? most : maxMorselBytes);
                    final long reserved = slot.reserved;
                    if (wanted <= reserved) {
                        changeAhead(wanted - reserved);
                        slot.reserved = wanted;
                        return most;
                    }
                    final long leastExtra = Math.max(0, (isBounded ? held + least : wanted) - reserved);
                    final long extra = tryChargeAhead(leastExtra, wanted - reserved);
                    if (extra < 0) {
                        addWaiter(driver, ordinal, WAIT_AHEAD, leastExtra, isWoken);
                        return -1;
                    }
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
     * Moves the head past a drained morsel. The new head leaves the capacity for running ahead, also when it lies at or
     * past the end, as a morsel claimed before a stop moved the end does.
     */
    private void advance() {
        final Slot retired = slot(nextOrdinal);
        final int retiredOrdinal = nextOrdinal;
        nextOrdinal++;
        final Slot head = slot(nextOrdinal);
        changeAhead(-contribution(head));
        // storage that later batches of other morsels still read moves to the new head
        for (int entry = 0, n = owners.entryCount(); entry < n; entry++) {
            if (owners.isCounted(entry) && owners.tagOf(entry) == retiredOrdinal) {
                owners.setTag(entry, nextOrdinal);
                head.bytes += owners.capacityOf(entry);
                retired.bytes -= owners.capacityOf(entry);
            }
        }
        retired.clear();
    }

    private void changeAhead(long delta) {
        aheadBytes += delta;
        final QueryBudget budget = aheadAccount.getBudget();
        if (budget != null && delta != 0 && budget.changeGatherAhead(aheadAccount, delta)) {
            releasedAheadBudget = budget;
        }
    }

    private void changeSlotBytes(int ordinal, long delta) {
        final Slot slot = slot(ordinal);
        if (ordinal == nextOrdinal) {
            slot.bytes += delta;
        } else {
            final long before = contribution(slot);
            slot.bytes += delta;
            changeAhead(contribution(slot) - before);
        }
    }

    /**
     * Counts the wait for the gather's monitor, which began at {@code requested}, once the caller holds it. The gather
     * guards its state with its monitor, whose contended waits allocate nothing, where a contended
     * {@link java.util.concurrent.locks.ReentrantLock} queues a new node at every publish and take that meet.
     */
    private void enter(long requested) {
        if (IS_LOCK_TIMED) {
            lockAcquired = clock.getTicks();
            evidence.addLockWait(lockAcquired - requested);
        }
    }

    /**
     * Counts the hold of the gather's monitor before the caller leaves it, after a hold that released no capacity ahead
     * of the head.
     */
    private void exit() {
        assert releasedAheadBudget == null;
        if (IS_LOCK_TIMED) {
            evidence.addLockHold(clock.getTicks() - lockAcquired);
        }
    }

    /**
     * Counts the hold of the gather's monitor before the caller leaves it, and returns the budget whose waiting exchanges
     * the caller wakes once it left the monitor, after the hold released capacity ahead of the head, or null.
     */
    private @Nullable QueryBudget exitReleasing() {
        final QueryBudget released = releasedAheadBudget;
        releasedAheadBudget = null;
        if (IS_LOCK_TIMED) {
            evidence.addLockHold(clock.getTicks() - lockAcquired);
        }
        return released;
    }

    /**
     * The time a caller asks for the gather's monitor, which {@link #enter(long)} counts the wait from where the gather
     * times its monitor, see {@link #IS_LOCK_TIMED}; 0 where it does not.
     */
    private long lockRequested() {
        return IS_LOCK_TIMED ? clock.getTicks() : 0;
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
        for (int ordinal = nextOrdinal + 1, hi = Math.min(end, nextOrdinal + window); ordinal < hi; ordinal++) {
            final Slot slot = slot(ordinal);
            if (slot.size() > 0 || slot.isComplete) {
                waitedOrdinal = nextOrdinal;
                evidence.addHeadWait();
                return;
            }
        }
    }

    private void remove(BatchLease lease) {
        unaccount(lease);
        released.add(lease);
    }

    /**
     * Returns to their drivers the leases that left the gather, one at a time, as both the consumer and the producers
     * return them. A lease lets go of its storage here, outside the lock.
     */
    private @Nullable Throwable returnReleased(@Nullable Throwable failure) {
        while (true) {
            final BatchLease lease;
            final long requested = lockRequested();
            synchronized (this) {
                enter(requested);
                try {
                    final int n = released.size();
                    if (n == 0) {
                        return failure;
                    }
                    lease = released.getQuick(n - 1);
                    released.setPos(n - 1);
                } finally {
                    exit();
                }
            }
            try {
                lease.getOwner().addFreeLease(lease);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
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
        return slots.getQuick(ordinal % window);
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
            if (isAdvanced) {
                drainHeadWaiters(wakeups);
            }
            if (isAdvanced || isReleased) {
                drainWaiters(headWaiters, wakeups);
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
            charged = Math.min(most, slotByteLimit() * driverCount - aheadBytes);
            if (charged < least) {
                return -1;
            }
        }
        aheadBytes += charged;
        return charged;
    }

    /**
     * The capacity of the owners of {@code lease} that no queued or borrowed lease reads yet.
     */
    private long unheldBytes(BatchLease lease) {
        final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
        long bytes = 0;
        for (int i = 0, n = leaseOwners.size(); i < n; i++) {
            final BufferOwner owner = leaseOwners.getQuick(i);
            if (!owners.isCounted(owner)) {
                bytes += owner.getCapacity();
            }
        }
        return bytes;
    }

    /**
     * Counts one lease fewer that reads each owner of {@code lease}; the last one takes an owner's capacity off the
     * slot charged for it.
     */
    private void unaccount(BatchLease lease) {
        final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
        for (int i = 0, n = leaseOwners.size(); i < n; i++) {
            final int entry = owners.remove(leaseOwners.getQuick(i));
            if (entry >= 0) {
                changeSlotBytes(owners.tagOf(entry), -owners.capacityOf(entry));
            }
        }
    }

    /**
     * The leases of a morsel that the consumer has not taken, at most {@link #MAX_SLOT_LEASES}, see
     * {@link OrderedGather#publish}, in a ring that a morsel's batches pass through however many it publishes, and the
     * capacity charged to the morsel.
     */
    private static final class Slot {
        private final AsyncQueryErrorState error = new AsyncQueryErrorState("unexpected filter error");
        private final ObjList<BatchLease> leases = new ObjList<>(MAX_SLOT_LEASES);
        private long bytes;
        private int head;
        private boolean isComplete;
        private long reserved;
        private int size;

        Slot() {
            leases.setPos(MAX_SLOT_LEASES);
        }

        void add(BatchLease lease) {
            assert size < MAX_SLOT_LEASES;
            leases.setQuick((head + size++) % MAX_SLOT_LEASES, lease);
        }

        void clear() {
            assert size == 0 && bytes == 0 && reserved == 0 : "slot retired with storage [bytes=" + bytes + ", reserved=" + reserved + ']';
            head = 0;
            error.clear();
            isComplete = false;
        }

        BatchLease poll() {
            final BatchLease lease = leases.getQuick(head);
            leases.setQuick(head, null);
            head = (head + 1) % MAX_SLOT_LEASES;
            size--;
            return lease;
        }

        int size() {
            return size;
        }
    }
}
