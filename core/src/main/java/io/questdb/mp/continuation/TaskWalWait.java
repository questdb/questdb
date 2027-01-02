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

package io.questdb.mp.continuation;

import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.Nullable;

/**
 * A saved-state wait for a WAL table's writer to reach a transaction. Reused across the waits of its owner.
 */
public final class TaskWalWait extends TaskWaitRegistration {
    private final Target target;

    public TaskWalWait() {
        this(new Target());
    }

    public TaskWalWait(
            SeqTxnTracker tracker,
            long targetTxn,
            TimerShards timers,
            MillisecondClock clock,
            long wakeIntervalMillis,
            @Nullable FiberCancellationSignal cancellation,
            long cancellationGeneration,
            @Nullable FiberCancellationSignal supplementalCancellation,
            long supplementalGeneration
    ) {
        this();
        ofTarget(tracker, targetTxn);
        of(timers, clock, wakeIntervalMillis, cancellation, cancellationGeneration, supplementalCancellation, supplementalGeneration);
    }

    private TaskWalWait(Target target) {
        super(target);
        this.target = target;
    }

    public void ofTarget(SeqTxnTracker tracker, long targetTxn) {
        target.tracker = tracker;
        target.txn = targetTxn;
    }

    private static final class Target implements Source {
        private SeqTxnTracker tracker;
        private long txn;

        @Override
        public boolean register(FiberWaitCoordinator coordinator, long token) {
            return tracker.registerWaiter(coordinator.acquireWal(token, txn)) == SourceRegistrationResult.ACCEPTED;
        }
    }
}
