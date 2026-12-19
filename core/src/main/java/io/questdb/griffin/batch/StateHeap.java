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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;

/**
 * The variable-size state of the groups of one aggregation: a chunked native arena that holds what a group's state
 * record points to, such as a hash set, a map, a sketch or a text, which grows with the values the group reads. The
 * kernels of the aggregation bind their flyweights to {@link #allocator()} once, as they are built, and are confined to
 * the driver that owns the aggregation, as the heap is.
 * <p>
 * The heap charges the query's tracker, whose charge past the limit first asks the query's budget to give back
 * reclaimable memory, and frees every chunk at once when the aggregation closes or releases. A merge may leave a group
 * of one aggregation pointing into the heap of another, as legacy's merge of map values does: the heaps of the partial
 * states of an execution live until the execution releases them, after the last reader of the merged groups.
 */
final class StateHeap implements QuietCloseable {
    private final GroupByAllocator allocator;
    private boolean used;

    StateHeap(CairoConfiguration configuration) {
        allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
    }

    /**
     * The allocator of the heap, which the flyweights of a kernel's state allocate through.
     */
    GroupByAllocator allocator() {
        used = true;
        return allocator;
    }

    /**
     * Frees every block of the heap at once, which an open heap then allocates again: the states of the groups that
     * pointed into it are dropped.
     */
    void clear() {
        if (allocator.allocated() > 0) {
            allocator.clear();
        }
    }

    @Override
    public void close() {
        Misc.free(allocator);
    }

    boolean isUsed() {
        return used;
    }

    /**
     * Opens the heap for an execution whose allocations charge {@code tracker}.
     */
    void open(MemoryTracker tracker) {
        allocator.setMemoryTracker(tracker);
        allocator.reopen();
    }
}
