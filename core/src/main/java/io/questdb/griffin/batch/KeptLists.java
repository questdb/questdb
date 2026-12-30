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
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Native lists that Java fills anew in each execution, such as the frames of a scan. They stay for the next one where the
 * execution has an {@link ExecutionMemory}, and go with it otherwise.
 * <p>
 * The query pays for all that the lists take while they are open, as if it had made them, and nobody pays between two
 * executions. The memory only counts what stays.
 */
public abstract class KeptLists implements ExecutionMemory.Kept, QuietCloseable {
    // what the memory counts
    private long idleBytes;
    private @Nullable ExecutionMemory memory;
    private @Nullable MemoryTracker tracker;

    @Override
    public void close() {
        destroy();
    }

    @Override
    public void destroy() {
        free();
        count(0);
    }

    /**
     * Opens the lists to an execution, whose {@code memory}, or null, keeps them, and whose {@code tracker}, or null, pays for them.
     */
    public void open(@Nullable ExecutionMemory memory, @Nullable MemoryTracker tracker) {
        assert idleBytes == 0 || this.memory == memory : "lists belong to one execution";
        this.memory = memory;
        this.tracker = tracker;
        try {
            setTracker(tracker);
        } catch (Throwable th) {
            destroy();
            throw th;
        }
    }

    /**
     * Ends the execution, again if it has ended.
     */
    public void release() {
        if (memory == null) {
            free();
        } else {
            clear();
            final long bytes = getBytes();
            Unsafe.releaseHeldMemory(bytes, tracker);
            count(bytes);
        }
        setTracker(null);
        tracker = null;
    }

    @Override
    public boolean isBlock() {
        return true;
    }

    @Override
    public void renew() {
        // the next execution finds the lists empty
    }

    /**
     * Drops the content of the lists, and what else belongs to the execution.
     */
    protected abstract void clear();

    /**
     * Frees the lists, which their tracker no longer pays for, and drops what {@link #clear} does.
     */
    protected abstract void free();

    /**
     * The bytes that {@link #setTracker} has a tracker pay for.
     */
    protected abstract long getBytes();

    /**
     * Has {@code tracker}, or none, pay for the lists, those that they have included.
     */
    protected abstract void setTracker(@Nullable MemoryTracker tracker);

    private void count(long bytes) {
        if (bytes != idleBytes) {
            memory.count(bytes - idleBytes);
            if (idleBytes == 0) {
                memory.add(this);
            } else if (bytes == 0) {
                memory.remove(this);
            }
            idleBytes = bytes;
        }
    }
}
