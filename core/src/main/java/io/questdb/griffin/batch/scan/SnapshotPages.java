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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BufferOwner;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The owner of the batches of a native frame: the mapped pages of the reader snapshot, which the batches keep readable
 * however long they outlive the scan.
 */
final class SnapshotPages extends BufferOwner {
    // volatile release after free() completes guarantees cross-thread reuse cannot race with snapshot teardown
    private volatile boolean isFreed = true;
    private @Nullable TableReaderSnapshot snapshot;

    SnapshotPages(TableReaderSnapshot snapshot) {
        reuse(snapshot);
    }

    @Override
    public long getCapacity() {
        return 0;
    }

    @Override
    public boolean isLasting() {
        return true;
    }

    boolean isReusable() {
        return isFreed;
    }

    void reuse(TableReaderSnapshot snapshot) {
        assert isFreed && isUnreferenced() && this.snapshot == null;
        snapshot.retain();
        this.snapshot = snapshot;
        isFreed = false;
        acquire();
    }

    @Override
    public @Nullable Throwable free(@Nullable Throwable failure) {
        final TableReaderSnapshot s = snapshot;
        snapshot = null;
        try {
            return Misc.freeBestEffort(failure, s);
        } finally {
            isFreed = true;
        }
    }

    @Override
    public @Nullable MemoryTracker getMemoryTracker() {
        return null;
    }
}
