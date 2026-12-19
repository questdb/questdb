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

import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The delivery of an execution that runs one driver: the driver publishes one batch at a time and parks until the
 * consumer, which took it, asks for the next and returns it. A consumer on one driver compares no order token, so a
 * sequenced output reaches it in order.
 */
final class DirectHandoff extends SegmentDelivery.Headless {
    private boolean isStopped;
    // the batch the driver published that the consumer has not taken yet
    private @Nullable BatchLease pending;
    // the batch the consumer took last, which it reads until its next take
    private @Nullable BatchLease taken;

    DirectHandoff(MorselScheduler scheduler, boolean isArrivalFailure) {
        super(scheduler, isArrivalFailure);
    }

    @Override
    synchronized void open(@Nullable MemoryTracker tracker, int driverCount) {
        super.open(tracker, driverCount);
        isStopped = false;
    }

    @Override
    public synchronized int publish(BatchLease lease) {
        assert pending == null;
        lease.getOwner().parkPublished();
        pending = lease;
        return PUBLISH_PARKED;
    }

    @Override
    public synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        failure = returnLease(taken, failure);
        failure = returnLease(pending, failure);
        taken = null;
        pending = null;
        isStopped = false;
        return failure;
    }

    @Override
    public synchronized void stop() {
        isStopped = true;
    }

    @Override
    public synchronized @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        if (taken != null) {
            final BatchLease lease = taken;
            taken = null;
            final BatchDriver driver = lease.getOwner();
            driver.addFreeLease(lease);
            if (!isStopped) {
                wakeups.add(driver);
            }
        }
        taken = pending;
        pending = null;
        return taken;
    }

    private static @Nullable Throwable returnLease(@Nullable BatchLease lease, @Nullable Throwable failure) {
        if (lease != null) {
            try {
                lease.getOwner().addFreeLease(lease);
            } catch (Throwable th) {
                return Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }
}
