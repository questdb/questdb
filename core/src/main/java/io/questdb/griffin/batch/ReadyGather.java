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
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.function.IntConsumer;

/**
 * The delivery to a consumer that reads no order, or of one driver, whose batches arrive in order: the consumer takes
 * the batches in the order they arrive. A driver goes on producing while it holds fewer batches the consumer has not
 * returned than {@link #leaseLimit} and, past its first, no more distinct storage than a slot of an
 * {@link OrderedGather} may hold; it parks otherwise, until the consumer returned half of them, so a driver that keeps
 * ahead of its consumer costs no scheduler round trip per batch. Under a query memory limit each driver counts as one
 * writer of batches, see {@link QueryBudget.Kind#BATCH_WRITERS}, and parks after each batch, until the consumer returns
 * the one before it.
 */
final class ReadyGather extends SegmentDelivery.Headless implements QueryBudget.PageEvictor {
    // the batches a driver may hold at once without a query memory limit
    private static final int UNLIMITED_LEASE_LIMIT = 8;
    // registers this gather with QueryBudget.pageEvictors under a memory limit without changing gatherCount
    private final QueryBudget.Handle evictorAccount = new QueryBudget.Handle(QueryBudget.Kind.PAGE_EVICTOR, this);
    private final int maxDriverCount;
    private @Nullable IntConsumer gatherWaitObserver;
    // the lists of the published batches, from here to ready: null before the first execution that publishes any, as a
    // driver that runs alone hands its batches over itself, see #openAlone
    // for each driver, the distinct storage its batches that the consumer has not returned read
    private long[] heldBytes;
    // for each driver, its batches the consumer has not returned: queued, or the one it reads
    private int[] heldLeases;
    private LeaseDrainer leaseDrainer;
    // for each driver, the morsel of its last batch
    private int[] ordinals;
    // the storage owners the batches that the consumer has not returned read, each tagged with its driver
    private OwnerTally owners;
    private ParkedPageEvictor pageEvictor;
    private @Nullable ParallelEncodeContext parallelEncode;
    private ArrayDeque<BatchLease> ready;
    // whether the last take found every morsel delivered
    private boolean isEnded;
    private boolean isStopped;
    // the batches a driver may hold at once in this execution
    private int leaseLimit;
    private int parkedCount;
    // the rows queued in ready, which the consumer has not taken yet
    private long queuedRows;
    private BatchLease taken;

    /**
     * A gather of the batches of at most {@code maxDriverCount} drivers at once.
     */
    ReadyGather(MorselCoordinator scheduler, boolean isArrivalFailure, int maxDriverCount) {
        super(scheduler, isArrivalFailure);
        this.maxDriverCount = maxDriverCount;
    }

    /**
     * Lock-free open for a single driver executing directly on the owner thread without publishing leases.
     */
    void openAlone(@Nullable MemoryTracker tracker) {
        super.open(tracker, 1);
    }

    @Override
    synchronized void open(@Nullable MemoryTracker tracker, int driverCount) {
        open(tracker, driverCount, null);
    }

    synchronized void open(@Nullable MemoryTracker tracker, int driverCount, @Nullable IntConsumer gatherWaitObserver) {
        super.open(tracker, driverCount);
        if (ready == null) {
            heldBytes = new long[maxDriverCount];
            heldLeases = new int[maxDriverCount];
            leaseDrainer = new LeaseDrainer(this);
            ordinals = new int[maxDriverCount];
            owners = new OwnerTally();
            pageEvictor = new ParkedPageEvictor(this, maxDriverCount);
            ready = new ArrayDeque<>(maxDriverCount);
        }
        assert evictorAccount.getBudget() == null && taken == null && owners.getTotalCapacity() == 0;
        this.gatherWaitObserver = gatherWaitObserver;
        isEnded = false;
        isStopped = false;
        parkedCount = 0;
        leaseDrainer.reset();
        queuedRows = 0;
        leaseLimit = tracker != null && tracker.hasLimit() ? 1 : UNLIMITED_LEASE_LIMIT;
        owners.clear();
        Arrays.fill(heldBytes, 0);
        Arrays.fill(heldLeases, 0);
        Arrays.fill(ordinals, -1);
        pageEvictor.clear();
        if (driverCount > 1) {
            if (parallelEncode == null) {
                parallelEncode = new ParallelEncodeContext();
            }
            parallelEncode.reset(tracker, driverCount);
        }
        if (tracker != null && tracker.hasLimit()) {
            tracker.getBudget().register(evictorAccount);
        }
    }

    @Override
    public void evictParkedPages() {
        pageEvictor.evictParkedPages(null);
    }

    @Override
    public synchronized boolean onWakeKeepingPages(BatchDriver driver) {
        return pageEvictor.consumeWakeEviction(driver.getDriverIndex()) || mustReleasePages(driver);
    }

    @Override
    public synchronized boolean reparkAfterPageEviction(BatchDriver driver) {
        return pageEvictor.reparkAfterPageEviction(driver, isStopped);
    }

    @Override
    public @Nullable ParallelEncodeContext getParallelEncodeContext() {
        return driverCount > 1 ? parallelEncode : null;
    }

    @Override
    public synchronized boolean isEnded() {
        return isEnded;
    }

    /**
     * Queues the lease, and parks its driver once it holds as many batches as it may or, past its first, more storage
     * than a slot of an ordered gather, or refuses the lease once the consumer stopped.
     */
    @Override
    public int publish(BatchLease lease) {
        final int parked;
        final IntConsumer observer;
        synchronized (this) {
            if (isStopped) {
                return PUBLISH_STOPPED;
            }
            final BatchDriver driver = lease.getOwner();
            final int index = driver.getDriverIndex();
            if (ordinals[index] != lease.getOrdinal()) {
                // the driver let go of the pages of its last morsel, which the batches of that one alone hold
                ordinals[index] = lease.getOrdinal();
                heldBytes[index] += owners.moveTag(~index, index);
            }
            // the owners that no other batch of the driver that the consumer has not returned reads
            final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
            final long added = owners.add(leaseOwners, index);
            final int held = heldLeases[index] + 1;
            final long nextQueuedRows = queuedRows + lease.getView().getRowCount();
            final boolean willPark = !(nextQueuedRows < driver.getEnoughRows() && held < leaseLimit
                    && (held < 2 || heldBytes[index] + added <= OrderedGather.DEFAULT_SLOT_BYTE_LIMIT));
            if (willPark && driver.hasPages() && mustReleasePages(driver)) {
                owners.remove(leaseOwners);
                return PUBLISH_HOLDS_PAGES;
            }
            ready.addLast(lease);
            queuedRows = nextQueuedRows;
            heldBytes[index] += added;
            heldLeases[index] = held;
            if (!willPark) {
                return PUBLISH_ACCEPTED_HEAD;
            }
            if (!pageEvictor.isParked(index)) {
                parkedCount++;
            }
            parked = parkedCount;
            observer = gatherWaitObserver;
            pageEvictor.park(driver, true, true, false);
        }
        if (observer != null) {
            observer.accept(parked);
        }
        return PUBLISH_PARKED;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        final QueryBudget budgetToUnregister;
        synchronized (this) {
            stageDrain();
            if (taken != null) {
                unaccount(taken);
                leaseDrainer.add(taken);
                taken = null;
            }
            if (owners != null) {
                owners.clear();
            }
            isStopped = false;
            parkedCount = 0;
            pageEvictor.clear();
            budgetToUnregister = evictorAccount.getBudget();
            clearTracker();
        }
        if (budgetToUnregister != null) {
            budgetToUnregister.unregister(evictorAccount);
        }
        failure = leaseDrainer.returnReleased(failure, true);
        return parallelEncode != null ? parallelEncode.release(failure) : failure;
    }

    @Override
    public void stop() {
        if (parallelEncode != null) {
            parallelEncode.disable();
        }
        synchronized (this) {
            isStopped = true;
            parkedCount = 0;
            pageEvictor.clear();
            stageDrain();
        }
        CairoException.rethrowCleanupFailure(leaseDrainer.returnReleased(null, false));
    }

    /**
     * Returns the batch the consumer read to its driver, waking the driver once it holds no more than half the batches
     * it may, or than one under a query memory limit, and takes the next batch, returning those of morsels past the
     * last one the consumer needs, see {@link MorselScheduler#stopAfter}. A driver publishes the batches of a morsel
     * before it completes the morsel, so once the scheduler has every morsel complete, the batches queued now are the
     * last: the take that finds none ends the output.
     */
    @Override
    public @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        final BatchLease lease;
        synchronized (this) {
            if (taken != null) {
                // the driver has the batch back even when letting go of its storage fails
                final BatchLease previous = taken;
                taken = null;
                stageTaken(previous, wakeups);
            }
            final boolean isComplete = scheduler.isComplete();
            BatchLease next;
            while ((next = ready.pollFirst()) != null) {
                queuedRows -= next.getView().getRowCount();
                if (next.getOrdinal() < scheduler.end()) {
                    break;
                }
                stageTaken(next, wakeups);
            }
            taken = next;
            isEnded = next == null && isComplete;
            lease = next;
        }
        CairoException.rethrowCleanupFailure(leaseDrainer.returnReleased(null, false));
        return lease;
    }

    private boolean mustReleasePages(BatchDriver driver) {
        if (tracker == null || !tracker.hasLimit()) {
            return false;
        }
        final QueryBudget budget = tracker.getBudget();
        return driverCount > 1 || budget.hasDecodePageWaiters() || budget.hasOtherDecodeDrivers(driver.getSegment());
    }

    private void stageDrain() {
        BatchLease lease;
        while ((lease = ready.pollFirst()) != null) {
            queuedRows -= lease.getView().getRowCount();
            unaccount(lease);
            heldLeases[lease.getOwner().getDriverIndex()]--;
            leaseDrainer.add(lease);
        }
        assert queuedRows == 0;
    }

    /**
     * Stages {@code lease}, which the consumer took or needs no more, for return to its driver outside the monitor,
     * and wakes the driver once it holds no more than half the batches it may, or than one under a query memory limit.
     */
    private void stageTaken(BatchLease lease, ObjList<BatchDriver> wakeups) {
        final BatchDriver driver = lease.getOwner();
        final int index = driver.getDriverIndex();
        unaccount(lease);
        final int held = --heldLeases[index];
        if (pageEvictor.isParked(index) && (held == 0 || queuedRows < driver.getEnoughRows() && held <= Math.max(1, leaseLimit / 2) && (held < 2 || heldBytes[index] <= OrderedGather.DEFAULT_SLOT_BYTE_LIMIT))) {
            pageEvictor.markUnparked(index);
            parkedCount--;
            if (!isStopped) {
                wakeups.add(driver);
            }
        }
        leaseDrainer.add(lease);
    }

    /**
     * Counts one batch fewer that reads each owner of {@code lease}; the last one takes the owner's capacity off its
     * driver's.
     */
    private void unaccount(BatchLease lease) {
        final LongList freed = owners.remove(lease.getStorageOwners());
        for (int i = 0, n = freed.size(); i < n; i += 2) {
            final int index = (int) freed.getQuick(i);
            if (index >= 0) {
                heldBytes[index] -= freed.getQuick(i + 1);
            }
        }
    }
}
