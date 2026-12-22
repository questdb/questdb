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
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.Arrays;

/**
 * The delivery to a consumer that reads no order, or of one driver, whose batches arrive in order: the consumer takes
 * the batches in the order they arrive. A driver goes on producing while it holds fewer batches the consumer has not
 * returned than {@link #leaseLimit} and, past its first, no more distinct storage than a slot of an
 * {@link OrderedGather} may hold; it parks otherwise, until the consumer returned half of them, so a driver that keeps
 * ahead of its consumer costs no scheduler round trip per batch. Under a query memory limit each driver counts as one
 * writer of batches, see {@link QueryBudget.Kind#BATCH_WRITERS}, and parks after each batch, until the consumer returns
 * the one before it.
 */
final class ReadyGather extends SegmentDelivery.Headless {
    // the batches a driver may hold at once without a query memory limit
    private static final int UNLIMITED_LEASE_LIMIT = 8;
    // for each driver, the distinct storage its batches that the consumer has not returned read
    private final long[] heldBytes;
    // for each driver, its batches the consumer has not returned: queued, or the one it reads
    private final int[] heldLeases;
    // for each driver, whether the gather parked it until the consumer returns its batches
    private final boolean[] isParked;
    // the storage owners the batches that the consumer has not returned read, each tagged with its driver
    private final OwnerTally owners = new OwnerTally();
    private final ArrayDeque<BatchLease> ready;
    // whether the last take found every morsel delivered
    private boolean isEnded;
    private boolean isStopped;
    // the batches a driver may hold at once in this execution
    private int leaseLimit;
    private BatchLease taken;

    /**
     * A gather of the batches of at most {@code maxDriverCount} drivers at once.
     */
    ReadyGather(MorselScheduler scheduler, boolean isArrivalFailure, int maxDriverCount) {
        super(scheduler, isArrivalFailure);
        ready = new ArrayDeque<>(maxDriverCount);
        heldBytes = new long[maxDriverCount];
        heldLeases = new int[maxDriverCount];
        isParked = new boolean[maxDriverCount];
    }

    @Override
    synchronized void open(@Nullable MemoryTracker tracker, int driverCount) {
        super.open(tracker, driverCount);
        assert taken == null && owners.capacity() == 0;
        isEnded = false;
        isStopped = false;
        leaseLimit = tracker != null && tracker.hasLimit() ? 1 : UNLIMITED_LEASE_LIMIT;
        owners.clear();
        Arrays.fill(heldBytes, 0);
        Arrays.fill(heldLeases, 0);
        Arrays.fill(isParked, false);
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
    public synchronized int publish(BatchLease lease) {
        if (isStopped) {
            return PUBLISH_STOPPED;
        }
        ready.addLast(lease);
        final BatchDriver driver = lease.getOwner();
        final int index = driver.getDriverIndex();
        account(lease, index);
        final int held = ++heldLeases[index];
        if (held < leaseLimit && (held < 2 || heldBytes[index] <= OrderedGather.DEFAULT_SLOT_BYTE_LIMIT)) {
            return PUBLISH_ACCEPTED_HEAD;
        }
        isParked[index] = true;
        driver.parkPublished();
        return PUBLISH_PARKED;
    }

    @Override
    public synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        failure = drain(failure);
        if (taken != null) {
            unaccount(taken);
            failure = returnLease(taken, failure);
            taken = null;
        }
        isStopped = false;
        return failure;
    }

    @Override
    public synchronized void stop() {
        isStopped = true;
        CairoException.rethrowCleanupFailure(drain(null));
    }

    /**
     * Returns the batch the consumer read to its driver, waking the driver once it holds no more than half the batches
     * it may, or than one under a query memory limit, and takes the next batch, returning those of morsels past the
     * last one the consumer needs, see {@link MorselScheduler#stopAfter}. A driver publishes the batches of a morsel
     * before it completes the morsel, so once the scheduler has every morsel complete, the batches queued now are the
     * last: the take that finds none ends the output.
     */
    @Override
    public synchronized @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        if (taken != null) {
            // the driver has the batch back even when letting go of its storage fails
            final BatchLease previous = taken;
            taken = null;
            returnTaken(previous, wakeups);
        }
        final boolean isComplete = scheduler.isComplete();
        BatchLease lease;
        while ((lease = ready.pollFirst()) != null && lease.getOrdinal() >= scheduler.end()) {
            returnTaken(lease, wakeups);
        }
        taken = lease;
        isEnded = lease == null && isComplete;
        return lease;
    }

    private static @Nullable Throwable returnLease(BatchLease lease, @Nullable Throwable failure) {
        try {
            lease.getOwner().addFreeLease(lease);
            return failure;
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    /**
     * Counts the storage owners {@code lease} reads for driver {@code index}: an owner no other batch of the driver
     * that the consumer has not returned reads adds its capacity to the driver's.
     */
    private void account(BatchLease lease, int index) {
        final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
        for (int i = 0, n = leaseOwners.size(); i < n; i++) {
            final int entry = owners.add(leaseOwners.getQuick(i), index);
            if (entry >= 0) {
                heldBytes[index] += owners.capacityOf(entry);
            }
        }
    }

    private @Nullable Throwable drain(@Nullable Throwable failure) {
        BatchLease lease;
        while ((lease = ready.pollFirst()) != null) {
            unaccount(lease);
            heldLeases[lease.getOwner().getDriverIndex()]--;
            failure = returnLease(lease, failure);
        }
        return failure;
    }

    /**
     * Returns {@code lease}, which the consumer took or needs no more, to its driver, and wakes the driver once it
     * holds no more than half the batches it may, or than one under a query memory limit.
     */
    private void returnTaken(BatchLease lease, ObjList<BatchDriver> wakeups) {
        final BatchDriver driver = lease.getOwner();
        final int index = driver.getDriverIndex();
        unaccount(lease);
        if (--heldLeases[index] <= Math.max(1, leaseLimit / 2) && isParked[index]) {
            isParked[index] = false;
            if (!isStopped) {
                wakeups.add(driver);
            }
        }
        driver.addFreeLease(lease);
    }

    /**
     * Counts one batch fewer that reads each owner of {@code lease}; the last one takes the owner's capacity off its
     * driver's.
     */
    private void unaccount(BatchLease lease) {
        final ObjList<BufferOwner> leaseOwners = lease.getStorageOwners();
        for (int i = 0, n = leaseOwners.size(); i < n; i++) {
            final int entry = owners.remove(leaseOwners.getQuick(i));
            if (entry >= 0) {
                heldBytes[owners.tagOf(entry)] -= owners.capacityOf(entry);
            }
        }
    }
}
