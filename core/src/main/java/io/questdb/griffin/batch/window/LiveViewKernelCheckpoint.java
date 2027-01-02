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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSource;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;

/**
 * The checkpoint codec of a window family's kernel in a live view: it writes the state the kernel keeps for a partition
 * as the checkpoint state page legacy's window function of the same call writes for it, byte for byte, and reads such a
 * page back into the kernel's state, so that a checkpoint either engine writes restores on the other (doc 19,
 * "interchangeable state").
 */
interface LiveViewKernelCheckpoint {
    /**
     * The checkpoint state format version of legacy's function of the call, which names the layout the codec writes.
     */
    int formatVersion();

    /**
     * Initializes new state, including any bytes that legacy can checkpoint before the first non-NULL value.
     */
    default void initialize(WindowKernel kernel, long state) {
        kernel.initialize(state);
    }

    /**
     * Whether legacy's function of the call keeps the dirty set of the partitions the anchor dispatch saw since the
     * last seal, which lets the next seal write those partitions only, and records the partitions the frontier sweep
     * drops in it.
     */
    boolean isDirtyTracked();

    /**
     * Writes the state of a partition, which the kernel keeps at {@code state}, as legacy's function writes the state
     * of the partition.
     */
    void freeze(LiveViewStatePageWriter sink, long state);

    /**
     * Relocates any buffers referenced by a copy of the state record to the survivors' arena.
     */
    default void relocate(long source, long target, GroupByAllocator heap) {
    }

    /**
     * Resets the state of a partition at {@code state} as legacy's function resets it when the anchor of the
     * partition's key changes.
     */
    void reset(long state);

    /**
     * Reads a state page legacy's function wrote, from {@code offset} of {@code source}, into the state at
     * {@code state}, every byte of the kernel's state written, and returns the offset after the bytes it read.
     */
    long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap);

    /**
     * The durable chunked encoding of a call that also has an in-memory whole-partition page for O3 repair.
     */
    interface Ring extends LiveViewKernelCheckpoint {
        void freezeRing(LiveViewCheckpointRingStateSink sink, long state);

        void restoreRing(LiveViewCheckpointRingStateSource source, long state, GroupByAllocator heap);
    }
}
