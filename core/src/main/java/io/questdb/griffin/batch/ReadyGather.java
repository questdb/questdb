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

/**
 * The delivery of several drivers to a consumer that reads no order: the consumer takes the batches in the order they
 * arrive, and keeps each producer parked with its frame live until it returns the producer's batch.
 */
final class ReadyGather extends SegmentDelivery.Headless {
    private final ArrayDeque<BatchLease> ready;
    private boolean isStopped;
    private BatchLease taken;

    /**
     * A gather of the batches of at most {@code maxDriverCount} drivers at once.
     */
    ReadyGather(MorselScheduler scheduler, boolean isArrivalFailure, int maxDriverCount) {
        super(scheduler, isArrivalFailure);
        ready = new ArrayDeque<>(maxDriverCount);
    }

    @Override
    synchronized void open(@Nullable MemoryTracker tracker, int driverCount) {
        super.open(tracker, driverCount);
        isStopped = false;
    }

    /**
     * Queues the lease and parks its driver, or refuses the lease once the consumer stopped.
     */
    @Override
    public synchronized int publish(BatchLease lease) {
        if (isStopped) {
            return PUBLISH_STOPPED;
        }
        ready.addLast(lease);
        lease.getOwner().parkPublished();
        return PUBLISH_PARKED;
    }

    @Override
    public synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        failure = drain(failure);
        if (taken != null) {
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

    @Override
    public synchronized @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        if (taken != null) {
            final BatchLease previous = taken;
            taken = null;
            if (!isStopped) {
                wakeups.add(previous.getOwner());
            }
            previous.getOwner().addFreeLease(previous);
        }
        taken = ready.pollFirst();
        return taken;
    }

    private static @Nullable Throwable returnLease(BatchLease lease, @Nullable Throwable failure) {
        try {
            lease.getOwner().addFreeLease(lease);
            return failure;
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    private @Nullable Throwable drain(@Nullable Throwable failure) {
        BatchLease lease;
        while ((lease = ready.pollFirst()) != null) {
            failure = returnLease(lease, failure);
        }
        return failure;
    }
}
