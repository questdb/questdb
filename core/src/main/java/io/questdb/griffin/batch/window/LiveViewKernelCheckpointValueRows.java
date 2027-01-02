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
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;

import static io.questdb.griffin.batch.window.WindowValueKernels.COUNT;
import static io.questdb.griffin.batch.window.WindowValueKernels.RING;

/**
 * Physical ROWS ring for FIRST, LAST and NTH. IGNORE NULLS stores a cached slot for FIRST and a cached value for LAST.
 */
final class LiveViewKernelCheckpointValueRows implements LiveViewKernelCheckpoint {
    private final long capacity;
    private final WindowKernel kernel;
    private final boolean lastIgnoresNulls;
    private final int tag;
    private final int width;

    LiveViewKernelCheckpointValueRows(WindowKernel kernel) {
        this.kernel = kernel;
        if (kernel instanceof WindowLagKernel last) {
            capacity = last.offset;
            tag = last.tag;
            lastIgnoresNulls = false;
        } else {
            final WindowValueKernels.Value value = (WindowValueKernels.Value) kernel;
            capacity = -value.lo;
            tag = value.tag;
            lastIgnoresNulls = value.keepsLastRowsCache;
        }
        width = WindowValues.widthOf(tag);
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long row = Unsafe.getLong(state + COUNT);
        final long next = row % capacity;
        if (lastIgnoresNulls) {
            LiveViewKernelCheckpointWords.freezeSignedValue(sink, state + WindowValueKernels.Value.VALUE, width);
        }
        sink.putLong(next);
        if (!lastIgnoresNulls && kernel instanceof WindowValueKernels.Value value) {
            if (value.isIgnoreNulls) {
                final long first = Unsafe.getLong(state + WindowValueKernels.Value.POSITION);
                // Legacy caches a prior row until its slot is overwritten. A hit on the current row is never cached.
                final long lastPrior = row - 1 + Math.min(value.hi, -1);
                sink.putLong(first >= WindowRing.baseOf(state + RING) && first <= lastPrior ? first % capacity : -1);
            } else {
                sink.putLong(Math.min(row, capacity));
            }
        }
        for (long slot = 0; slot < capacity; slot++) {
            final long position = positionOf(row, next, slot);
            if (position < 0) {
                freezeUnusedSlot(sink);
            } else {
                LiveViewKernelCheckpointWords.freezeValue(sink, WindowRing.addressOf(state + RING, width, position), width);
            }
        }
    }

    @Override
    public boolean isDirtyTracked() {
        return false;
    }

    @Override
    public void relocate(long source, long target, GroupByAllocator heap) {
        final long row = Unsafe.getLong(source + COUNT);
        final long first = WindowRing.baseOf(source + RING);
        WindowRing.initialize(target + RING, first);
        for (long i = first; i < row; i++) {
            final long entry = WindowRing.addressOf(source + RING, width, i);
            WindowValues.copy(width, entry, WindowRing.append(target + RING, heap, width, i));
        }
        Unsafe.putLong(target + COUNT, row);
    }

    @Override
    public void reset(long state) {
        WindowRing.rewind(state + RING, 0);
        Unsafe.putLong(state + COUNT, 0);
        if (kernel instanceof WindowValueKernels.Value value && value.isIgnoreNulls) {
            Unsafe.putLong(state + WindowValueKernels.Value.POSITION, -1);
            if (lastIgnoresNulls) {
                Unsafe.putLong(state + WindowValueKernels.Value.SCANNED, -1);
                WindowValues.putNull(tag, state + WindowValueKernels.Value.VALUE);
            }
        }
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        kernel.initialize(state);
        final long headerBytes = (lastIgnoresNulls ? Math.max(Long.BYTES, width) : 0L)
                + Long.BYTES
                + (!lastIgnoresNulls && kernel instanceof WindowValueKernels.Value ? Long.BYTES : 0L);
        if (headerBytes > source.size() - offset) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("truncated live view value ROWS checkpoint header");
        }
        if (lastIgnoresNulls) {
            offset = LiveViewKernelCheckpointWords.restoreSignedValue(source, offset, state + WindowValueKernels.Value.VALUE, width);
        }
        final long next = source.getLong(offset);
        offset += Long.BYTES;
        if (next < 0 || next >= capacity) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("invalid live view value ring position or count");
        }
        // Without a count the NULL-filled prefix behaves like a full ring with the stored rotation.
        long row = capacity + next;
        if (!lastIgnoresNulls && kernel instanceof WindowValueKernels.Value value) {
            final long word = source.getLong(offset);
            offset += Long.BYTES;
            if (value.isIgnoreNulls) {
                if (word < -1 || word >= capacity) {
                    throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("invalid live view first_value cached slot");
                }
                Unsafe.putLong(state + WindowValueKernels.Value.POSITION, word == -1 ? -1 : positionOf(row, next, word));
            } else {
                if (word < 0 || word > capacity || word < capacity && word != next) {
                    throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("invalid live view value ring position or count");
                }
                if (word < capacity) {
                    row = word;
                }
            }
        }
        final long ringBytes = capacity * width;
        if (ringBytes > source.size() - offset) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID).put("truncated live view value ROWS checkpoint");
        }
        final long first = Math.max(0, row - capacity);
        if (lastIgnoresNulls) {
            // The wire stores a value but no source position. Find its latest eligible row on the next fold.
            Unsafe.putLong(state + WindowValueKernels.Value.SCANNED, first - 1);
        }
        WindowRing.initialize(state + RING, first);
        for (long i = first; i < row; i++) {
            final long value = WindowRing.append(state + RING, heap, width, i);
            LiveViewKernelCheckpointWords.restoreValue(source, offset + (i % capacity) * width, value, width);
        }
        Unsafe.putLong(state + COUNT, row);
        return offset + ringBytes;
    }

    private long positionOf(long row, long next, long slot) {
        return row - next + slot - (slot >= next ? capacity : 0);
    }

    private void freezeUnusedSlot(LiveViewStatePageWriter sink) {
        switch (tag) {
            case ColumnType.DOUBLE -> sink.putDouble(Double.NaN);
            case ColumnType.DECIMAL8 -> sink.putByte(Decimals.DECIMAL8_NULL);
            case ColumnType.DECIMAL16 -> sink.putShort(Decimals.DECIMAL16_NULL);
            case ColumnType.DECIMAL32 -> sink.putInt(Decimals.DECIMAL32_NULL);
            case ColumnType.DECIMAL128 -> sink.putDecimal128(Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL);
            case ColumnType.DECIMAL256 -> sink.putDecimal256(Decimals.DECIMAL256_HH_NULL, Decimals.DECIMAL256_HL_NULL,
                    Decimals.DECIMAL256_LH_NULL, Decimals.DECIMAL256_LL_NULL);
            default -> sink.putLong(Numbers.LONG_NULL);
        }
    }
}
