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

import static io.questdb.griffin.batch.window.WindowValueKernels.COUNT;
import static io.questdb.griffin.batch.window.WindowValueKernels.RING;

/** A partitioned lag with offset 1 and an eight-byte value. Each row overwrites its sole physical slot, including NULL. */
final class LiveViewKernelCheckpointLag implements LiveViewKernelCheckpoint {
    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long count = Unsafe.getLong(state + COUNT);
        sink.putLong(0); // next physical slot
        sink.putLong(count);
        sink.putLong(lastValue(state, count));
    }

    @Override
    public boolean isDirtyTracked() {
        // BaseLagOverPartitionFunction has no dirty-map factory, so legacy seals its partition state with a full scan.
        return false;
    }

    @Override
    public void relocate(long source, long target, GroupByAllocator heap) {
        final long count = Unsafe.getLong(source + COUNT);
        putRing(target, count, lastValue(source, count), heap);
    }

    @Override
    public void reset(long state) {
        Unsafe.putLong(state + COUNT, 0);
        WindowRing.rewind(state + RING, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        final long count = source.getLong(offset + Long.BYTES);
        if (source.getLong(offset) != 0 || count < 0) {
            throw CairoException.critical(0).put("invalid live view LAG checkpoint position or count");
        }
        putRing(state, count, source.getLong(offset + 2 * Long.BYTES), heap);
        return offset + 3 * Long.BYTES;
    }

    private static long lastValue(long state, long count) {
        final long ring = state + RING;
        return WindowRing.isAllocated(ring) ? Unsafe.getLong(WindowRing.addressOf(ring, Long.BYTES, Math.max(0, count - 1))) : 0;
    }

    private static void putRing(long state, long count, long value, GroupByAllocator heap) {
        final long ring = state + RING;
        final long position = Math.max(0, count - 1);
        Unsafe.putLong(state + COUNT, count);
        WindowRing.initialize(ring, position);
        Unsafe.putLong(WindowRing.append(ring, heap, Long.BYTES, position), value);
    }
}
