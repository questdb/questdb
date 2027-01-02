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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Unsafe;

import static io.questdb.griffin.batch.window.WindowLagKernel.FixedRing.COUNT;
import static io.questdb.griffin.batch.window.WindowLagKernel.FixedRing.FIRST_IDX;
import static io.questdb.griffin.batch.window.WindowLagKernel.FixedRing.RING;

/**
 * Legacy checkpoint codec for partitioned LAG ({@code BaseLagOverPartitionFunction}): {@code firstIdx},
 * {@code count}, and {@code offset} raw 8-byte words from the partition's fixed ring slab.
 */
final class LiveViewKernelCheckpointLag implements LiveViewKernelCheckpoint {
    private final WindowLagKernel.FixedRing kernel;

    LiveViewKernelCheckpointLag(WindowLagKernel.FixedRing kernel) {
        this.kernel = kernel;
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long ring = Unsafe.getLong(state + RING);
        if (ring == 0) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("uninitialized live view LAG ring");
        }
        sink.putLong(Unsafe.getLong(state + FIRST_IDX));
        sink.putLong(Unsafe.getLong(state + COUNT));
        final long lagOffset = kernel.offset;
        for (long i = 0; i < lagOffset; i++) {
            sink.putLong(Unsafe.getLong(ring + (i << 3)));
        }
    }

    @Override
    public boolean isDirtyTracked() {
        // BaseLagOverPartitionFunction has no dirty-map factory, so legacy seals its partition state with a full scan.
        return false;
    }

    @Override
    public void relocate(long source, long target, GroupByAllocator heap) {
        // LiveViewKernelCall.retainPartitions skips compaction when retainsExpiredPartitions() is true.
        throw new AssertionError("LAG retains expired partitions and never relocates state");
    }

    @Override
    public void reset(long state) {
        // Legacy resetPartition() clears firstIdx and count while leaving the allocated ring slab intact.
        Unsafe.putLong(state + FIRST_IDX, 0);
        Unsafe.putLong(state + COUNT, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        final long lagOffset = kernel.offset;
        final long firstIdx = source.getLong(offset);
        final long count = source.getLong(offset + Long.BYTES);
        long pos = offset + 2 * Long.BYTES;
        if (firstIdx < 0 || firstIdx >= lagOffset || count < 0 || kernel.ringBytes > source.size() - pos) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("invalid live view LAG checkpoint position or count");
        }
        final long ring = heap.malloc(kernel.ringBytes);
        for (long i = 0; i < lagOffset; i++) {
            Unsafe.putLong(ring + (i << 3), source.getLong(pos));
            pos += Long.BYTES;
        }
        Unsafe.putLong(state + FIRST_IDX, firstIdx);
        Unsafe.putLong(state + COUNT, count);
        Unsafe.putLong(state + RING, ring);
        return pos;
    }
}
