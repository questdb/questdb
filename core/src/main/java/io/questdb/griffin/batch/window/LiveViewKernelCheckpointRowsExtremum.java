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
import io.questdb.std.Vect;

import static io.questdb.griffin.batch.window.WindowFrameKernels.LiveViewRowsExtremum.DEQUE_END;
import static io.questdb.griffin.batch.window.WindowFrameKernels.LiveViewRowsExtremum.DEQUE_START;
import static io.questdb.griffin.batch.window.WindowFrameKernels.LiveViewRowsExtremum.LO_IDX;
import static io.questdb.griffin.batch.window.WindowFrameKernels.LiveViewRowsExtremum.SLAB;

/**
 * Legacy checkpoint codec for bounded preceding ROWS MIN and MAX. Legacy writes {@code loIdx},
 * {@code dequeStartIndex}, {@code dequeEndIndex}, the {@code bufferSize} physical ring slots, and the
 * {@code dequeBufferSize} physical deque slots at their native column width.
 */
final class LiveViewKernelCheckpointRowsExtremum implements LiveViewKernelCheckpoint {
    private final WindowFrameKernels.LiveViewRowsExtremum kernel;

    LiveViewKernelCheckpointRowsExtremum(WindowFrameKernels.LiveViewRowsExtremum kernel) {
        this.kernel = kernel;
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long loIdx = Unsafe.getLong(state + LO_IDX);
        final long dqStart = Unsafe.getLong(state + DEQUE_START);
        final long dqEnd = Unsafe.getLong(state + DEQUE_END);
        final long slab = Unsafe.getLong(state + SLAB);
        if (slab == 0) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("uninitialized live view extremum ROWS slab");
        }
        sink.putLong(loIdx);
        sink.putLong(dqStart);
        sink.putLong(dqEnd);
        final long bufSize = kernel.bufferSize;
        final long dqSize = kernel.dequeBufferSize;
        final int width = kernel.width;
        final int shift = kernel.shift;
        for (long i = 0; i < bufSize; i++) {
            LiveViewKernelCheckpointWords.freezeValue(sink, slab + (i << shift), width);
        }
        final long deque = slab + kernel.dequeOffset;
        for (long i = 0; i < dqSize; i++) {
            LiveViewKernelCheckpointWords.freezeValue(sink, deque + (i << shift), width);
        }
    }

    @Override
    public boolean isDirtyTracked() {
        return false;
    }

    @Override
    public void relocate(long source, long target, GroupByAllocator heap) {
        final long srcSlab = Unsafe.getLong(source + SLAB);
        if (srcSlab == 0) {
            Unsafe.putLong(target + SLAB, 0);
            return;
        }
        final long dstSlab = heap.malloc(kernel.slabBytes);
        Vect.memcpy(dstSlab, srcSlab, kernel.slabBytes);
        Unsafe.putLong(target + SLAB, dstSlab);
    }

    @Override
    public void reset(long state) {
        Unsafe.putLong(state + LO_IDX, 0);
        Unsafe.putLong(state + DEQUE_START, 0);
        Unsafe.putLong(state + DEQUE_END, 0);
        final long slab = Unsafe.getLong(state + SLAB);
        if (slab != 0) {
            // Legacy fills the ring with NULL sentinels and leaves deque slab bytes intact.
            kernel.fillRingNull(slab);
        }
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        final long bufSize = kernel.bufferSize;
        final long dqSize = kernel.dequeBufferSize;
        final long loIdx = source.getLong(offset);
        offset += Long.BYTES;
        long dqStart = source.getLong(offset);
        offset += Long.BYTES;
        long dqEnd = source.getLong(offset);
        offset += Long.BYTES;
        // Check bounds and remaining page length before allocating the slab.
        // At checkpoint rest the deque holds at most dequeBufferSize - 1 active entries.
        if (loIdx < 0 || loIdx >= bufSize || dqStart < 0 || dqEnd < dqStart || dqEnd - dqStart > kernel.maxDequeAtRest) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("invalid live view extremum ROWS ring or deque state");
        }
        if (kernel.slabBytes > source.size() - offset) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("truncated live view extremum ROWS checkpoint");
        }
        // Normalize legacy 10.3.0 checkpoints that persisted unbounded dequeStartIndex.
        if (dqStart >= dqSize) {
            final long dequeSize = dqEnd - dqStart;
            dqStart %= dqSize;
            dqEnd = dqStart + dequeSize;
        }
        final long slab = heap.malloc(kernel.slabBytes);
        final int width = kernel.width;
        final int shift = kernel.shift;
        for (long i = 0; i < bufSize; i++) {
            LiveViewKernelCheckpointWords.restoreValue(source, offset, slab + (i << shift), width);
            offset += width;
        }
        final long deque = slab + kernel.dequeOffset;
        for (long i = 0; i < dqSize; i++) {
            LiveViewKernelCheckpointWords.restoreValue(source, offset, deque + (i << shift), width);
            offset += width;
        }
        validateActiveDeque(slab, deque, loIdx, dqStart, dqEnd, bufSize, dqSize, shift);
        Unsafe.putLong(state + LO_IDX, loIdx);
        Unsafe.putLong(state + DEQUE_START, dqStart);
        Unsafe.putLong(state + DEQUE_END, dqEnd);
        Unsafe.putLong(state + SLAB, slab);
        return offset;
    }

    /**
     * Verifies that every active deque entry is non-NULL, monotonic, and present in chronological order in the active
     * ring window so future evictions preserve {@code dqEnd - dqStart < dequeBufferSize}.
     */
    private void validateActiveDeque(
            long slab,
            long deque,
            long loIdx,
            long dqStart,
            long dqEnd,
            long bufSize,
            long dqSize,
            int shift
    ) {
        final long dqLen = dqEnd - dqStart;
        if (dqLen == 0) {
            return;
        }
        final int tag = kernel.tag;
        final long activeRingCount = kernel.maxDequeAtRest;
        long ringPos = 0;
        long prevEntry = 0;
        for (long d = 0; d < dqLen; d++) {
            long dqSlot = dqStart + d;
            if (dqSlot >= dqSize) {
                dqSlot -= dqSize;
            }
            final long dqEntry = deque + (dqSlot << shift);
            if (WindowValues.isNull(tag, dqEntry) || prevEntry != 0 && kernel.isBetter(dqEntry, prevEntry)) {
                throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                        .put("corrupt live view extremum ROWS deque state");
            }
            boolean isMatched = false;
            while (ringPos < activeRingCount) {
                long rIdx = loIdx + ringPos++;
                if (rIdx >= bufSize) {
                    rIdx -= bufSize;
                }
                final long ringEntry = slab + (rIdx << shift);
                if (!WindowValues.isNull(tag, ringEntry) && kernel.isEqual(ringEntry, dqEntry)) {
                    isMatched = true;
                    break;
                }
            }
            if (!isMatched) {
                throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                        .put("corrupt live view extremum ROWS deque entry missing from ring");
            }
            prevEntry = dqEntry;
        }
    }
}
