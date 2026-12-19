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
import org.jetbrains.annotations.Nullable;

/**
 * The storage of a window or a morsel of a reader of a {@link MorselScan}, which the batches of the window keep, and
 * which its {@link MorselStoragePool} keeps for later windows and executions once the last of them releases it.
 */
abstract class PooledStorage extends BufferOwner {
    // the tracker of the execution that took the storage, which charges its memory
    @Nullable MemoryTracker tracker;
    // the execution of its pool that took the storage, which the pool tells apart from a later one that shares the
    // tracker, see MorselStoragePool#take
    int generation;

    @Override
    protected final @Nullable MemoryTracker getMemoryTracker() {
        return tracker;
    }

    /**
     * Frees the memory of the storage and keeps the storage, empty, for a later window of this execution or another.
     */
    abstract @Nullable Throwable clear(@Nullable Throwable failure);

    /**
     * Frees what the empty storage keeps for the execution that took it last, which a later execution must not read, and
     * keeps the storage for it.
     */
    abstract @Nullable Throwable forgetExecution(@Nullable Throwable failure);

    /**
     * The memory the storage kept for the next window as it was parked, see {@link #park}.
     */
    abstract long getKeptBytes();

    /**
     * Whether the storage may keep its memory for a later window of the execution: it holds a window, which the window
     * budget bounds.
     */
    abstract boolean isParkable();

    /**
     * Forgets the window the storage held and keeps its memory for the next one.
     */
    abstract @Nullable Throwable park(@Nullable Throwable failure);
}
