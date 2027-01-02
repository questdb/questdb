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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSource;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Unsafe;

/**
 * Bounded sliding RANGE extrema. The compact legacy page includes the ordered deque
 * values. Shared checkpoint chunks keep only the frame ring and its active prefix length; appending that prefix
 * to the monotonic deque recovers both its values and the ring positions needed for eviction.
 */
final class LiveViewKernelCheckpointRangeExtremum implements
        LiveViewKernelCheckpoint.Ring,
        LiveViewCheckpointRingStateSource.RowConsumer,
        LiveViewCheckpointRingStateSource.Decimal128RowConsumer,
        LiveViewCheckpointRingStateSource.Decimal256RowConsumer {
    private final WindowFrameKernels.Extremum kernel;
    private final boolean recoverLegacyMax;
    private long activeRows;
    private GroupByAllocator restoreHeap;
    private long restoredRows;
    private long restoreState;

    LiveViewKernelCheckpointRangeExtremum(WindowFrameKernels.Extremum kernel, boolean recoverLegacyMax) {
        this.kernel = kernel;
        this.recoverLegacyMax = recoverLegacyMax;
    }

    @Override
    public void accept(long timestamp, long value) {
        final long target = append(restoreState, restoredRows, timestamp, restoreHeap);
        switch (kernel.width) {
            case 1 -> Unsafe.putByte(target, (byte) value);
            case 2 -> Unsafe.putShort(target, (short) value);
            case 4 -> Unsafe.putInt(target, (int) value);
            default -> Unsafe.putLong(target, value);
        }
        finishRestoredRow(target);
    }

    @Override
    public void accept(long timestamp, long hi, long lo) {
        final long target = append(restoreState, restoredRows, timestamp, restoreHeap);
        Decimal128.put(hi, lo, target);
        finishRestoredRow(target);
    }

    @Override
    public void accept(long timestamp, long hh, long hl, long lh, long ll) {
        final long target = append(restoreState, restoredRows, timestamp, restoreHeap);
        Decimal256.put(hh, hl, lh, ll, target);
        finishRestoredRow(target);
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long ring = state + WindowFrameKernels.Extremum.RING;
        final long base = WindowRing.baseOf(ring);
        final long end = Unsafe.getLong(state + WindowFrameKernels.Extremum.END);
        final long deque = state + WindowFrameKernels.Extremum.DEQUE;
        final long front = WindowRing.baseOf(deque);
        final long tail = Unsafe.getLong(state + WindowFrameKernels.Extremum.DEQUE_END);
        sink.putLong(Unsafe.getLong(state + WindowFrameKernels.Extremum.FRAME_END) - base);
        sink.putLong(end - base);
        sink.putLong(tail - front);
        for (long i = base; i < end; i++) {
            final long entry = WindowRing.addressOf(ring, kernel.entrySize, i);
            sink.putLong(Unsafe.getLong(entry));
            LiveViewKernelCheckpointWords.freezeValue(sink, entry + Long.BYTES, kernel.width);
        }
        for (long i = front; i < tail; i++) {
            LiveViewKernelCheckpointWords.freezeValue(sink, WindowRing.addressOf(deque, kernel.entrySize, i) + Long.BYTES, kernel.width);
        }
    }

    @Override
    public void freezeRing(LiveViewCheckpointRingStateSink sink, long state) {
        final long ring = state + WindowFrameKernels.Extremum.RING;
        final long base = WindowRing.baseOf(ring);
        final long end = Unsafe.getLong(state + WindowFrameKernels.Extremum.END);
        // The shared header's unused scalar is NaN for DOUBLE and zero for integer and DECIMAL bindings.
        final long unusedScalar = kernel.tag == ColumnType.DOUBLE ? Double.doubleToRawLongBits(Double.NaN) : 0;
        sink.putScalarState(unusedScalar, Unsafe.getLong(state + WindowFrameKernels.Extremum.FRAME_END) - base);
        for (long i = base; i < end; i++) {
            final long entry = WindowRing.addressOf(ring, kernel.entrySize, i);
            LiveViewKernelCheckpointWords.freezeRangeRow(sink, Unsafe.getLong(entry), entry + Long.BYTES, kernel.width);
        }
    }

    @Override
    public boolean isDirtyTracked() {
        return true;
    }

    @Override
    public void relocate(long source, long target, GroupByAllocator heap) {
        final long ring = source + WindowFrameKernels.Extremum.RING;
        final long base = WindowRing.baseOf(ring);
        final long end = Unsafe.getLong(source + WindowFrameKernels.Extremum.END);
        final long frameEnd = Unsafe.getLong(source + WindowFrameKernels.Extremum.FRAME_END);
        kernel.initialize(target);
        for (long i = base; i < end; i++) {
            final long entry = WindowRing.addressOf(ring, kernel.entrySize, i);
            final long value = append(target, i - base, Unsafe.getLong(entry), heap);
            WindowValues.copy(kernel.width, entry + Long.BYTES, value);
            addToDeque(target, i - base, value, i < frameEnd, heap);
        }
        finish(target, end - base, frameEnd - base);
    }

    @Override
    public void reset(long state) {
        WindowRing.rewind(state + WindowFrameKernels.Extremum.RING, 0);
        WindowRing.rewind(state + WindowFrameKernels.Extremum.DEQUE, 0);
        Unsafe.putLong(state + WindowFrameKernels.Extremum.DEQUE_END, 0);
        finish(state, 0, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        if (3L * Long.BYTES > source.size() - offset) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("truncated live view checkpoint extremum RANGE header");
        }
        final long frameSize = source.getLong(offset);
        final long size = source.getLong(offset + Long.BYTES);
        final long dequeSize = source.getLong(offset + 2 * Long.BYTES);
        checkFrameSize(frameSize, size);
        if (dequeSize < 0 || dequeSize > frameSize) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("live view checkpoint extremum RANGE deque size mismatch");
        }
        offset += 3 * Long.BYTES;
        final long remaining = source.size() - offset;
        final long entryBytes = Long.BYTES + kernel.width;
        if (size > remaining / entryBytes) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("truncated live view checkpoint extremum RANGE entries");
        }
        final long afterRing = remaining - size * entryBytes;
        if (dequeSize > afterRing / kernel.width) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("truncated live view checkpoint extremum RANGE deque");
        }
        kernel.initialize(state);
        for (long i = 0; i < size; i++) {
            final long value = append(state, i, source.getLong(offset), heap);
            LiveViewKernelCheckpointWords.restoreValue(source, offset + Long.BYTES, value, kernel.width);
            addToDeque(state, i, value, i < frameSize, heap);
            offset += Long.BYTES + kernel.width;
        }
        final long deque = state + WindowFrameKernels.Extremum.DEQUE;
        final long rebuiltSize = Unsafe.getLong(state + WindowFrameKernels.Extremum.DEQUE_END);
        if (dequeSize < 0 || dequeSize > rebuiltSize) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("live view checkpoint extremum RANGE deque size mismatch");
        }
        final long missing = rebuiltSize - dequeSize;
        // Older DOUBLE MAX writers could evict +0 when -0 expired, then lose later nonpositive heads.
        // All active rows are still present. Match the retained suffix before using the rebuilt deque.
        if (missing > 0 && (!recoverLegacyMax
                || Unsafe.getDouble(WindowRing.addressOf(deque, kernel.entrySize, 0) + Long.BYTES) > 0)) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("live view checkpoint extremum RANGE deque size mismatch");
        }
        for (long i = missing; i < rebuiltSize; i++) {
            final long value = WindowRing.addressOf(deque, kernel.entrySize, i) + Long.BYTES;
            if (!matchesPageValue(source, offset, value)) {
                throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("live view checkpoint extremum RANGE deque value mismatch");
            }
            offset += kernel.width;
        }
        finish(state, size, frameSize);
        return offset;
    }

    @Override
    public void restoreRing(LiveViewCheckpointRingStateSource source, long state, GroupByAllocator heap) {
        final long size = source.getRowCount();
        activeRows = source.getFrameSize();
        checkFrameSize(activeRows, size);
        kernel.initialize(state);
        restoreState = state;
        restoreHeap = heap;
        restoredRows = 0;
        try {
            switch (kernel.width) {
                case Decimal128.BYTES ->
                        source.forEachRow((LiveViewCheckpointRingStateSource.Decimal128RowConsumer) this);
                case Decimal256.BYTES ->
                        source.forEachRow((LiveViewCheckpointRingStateSource.Decimal256RowConsumer) this);
                default -> source.forEachRow((LiveViewCheckpointRingStateSource.RowConsumer) this);
            }
            if (restoredRows != size) {
                throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("live view checkpoint extremum RANGE ring row count mismatch");
            }
            finish(state, size, activeRows);
        } finally {
            restoreState = 0;
            restoreHeap = null;
        }
    }

    private void addToDeque(long state, long position, long value, boolean active, GroupByAllocator heap) {
        if (WindowValues.isNull(kernel.tag, value)) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("live view checkpoint extremum RANGE ring value is null");
        }
        if (active) {
            kernel.push(state, heap, position, value);
        }
    }

    private long append(long state, long position, long timestamp, GroupByAllocator heap) {
        final long entry = WindowRing.append(state + WindowFrameKernels.Extremum.RING, heap, kernel.entrySize, position);
        Unsafe.putLong(entry, timestamp);
        return entry + Long.BYTES;
    }

    private void checkFrameSize(long frameSize, long size) {
        if (frameSize < 0 || frameSize > size || kernel.hi == 0 && frameSize != size) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("live view checkpoint extremum RANGE frame size mismatch");
        }
    }

    private void finishRestoredRow(long value) {
        addToDeque(restoreState, restoredRows, value, restoredRows < activeRows, restoreHeap);
        restoredRows++;
    }

    private boolean matchesPageValue(LiveViewStatePageReader source, long offset, long value) {
        return switch (kernel.width) {
            case 1 -> source.getByte(offset) == Unsafe.getByte(value);
            case 2 -> source.getShort(offset) == Unsafe.getShort(value);
            case 4 -> source.getInt(offset) == Unsafe.getInt(value);
            default -> {
                for (int limb = 0; limb < kernel.width; limb += Long.BYTES) {
                    if (source.getLong(offset + limb) != Unsafe.getLong(value + limb)) {
                        yield false;
                    }
                }
                yield true;
            }
        };
    }

    private static void finish(long state, long size, long frameSize) {
        Unsafe.putLong(state + WindowFrameKernels.Extremum.END, size);
        Unsafe.putLong(state + WindowFrameKernels.Extremum.FRAME_END, frameSize);
    }
}
