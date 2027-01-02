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
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;

/**
 * Preceding RANGE counts, sums, averages and positional values. COUNT stores contributing timestamps, SUM and AVG
 * store contributing timestamp/value pairs. FIRST and NTH with RESPECT NULLS retain every row. FIRST with IGNORE
 * NULLS retains contributing rows. LAST with RESPECT NULLS retains the newest eligible row plus pending rows,
 * including NULL. Compact pages keep the input width. Shared chunks store
 * narrow decimal inputs as signed long values.
 * A finite lower bound keeps a counted prefix followed by rows too recent for the upper bound. An unbounded
 * lower bound drops counted rows and keeps only pending rows. Both legacy encodings write the ring in logical order.
 */
abstract class LiveViewKernelCheckpointRange implements
        LiveViewKernelCheckpoint.Ring,
        LiveViewCheckpointRingStateSource.TimestampConsumer,
        LiveViewCheckpointRingStateSource.RowConsumer,
        LiveViewCheckpointRingStateSource.Decimal128RowConsumer,
        LiveViewCheckpointRingStateSource.Decimal256RowConsumer {
    private static final long COUNT_VALUE_BITS = Double.doubleToRawLongBits(1.0);
    final int countOffset;
    final int endOffset;
    final boolean includesCurrent;
    final boolean isBounded;
    final boolean sizeOnly;
    private final int entrySize;
    private final boolean isCountBoundedBySize;
    private final boolean keepsNulls;
    private final WindowKernel kernel;
    private final int ringOffset;
    // The scalar sum occupies [sumOffset, countOffset); a positional binding has no sum words.
    private final int sumOffset;
    private final int valueType;
    private final int valueWidth;
    // The durable reader delivers timestamps through a callback. The single-threaded view owns this codec.
    private GroupByAllocator restoreHeap;
    private long restoredRows;
    private long restoreState;

    private LiveViewKernelCheckpointRange(
            WindowKernel kernel,
            long lo,
            long hi,
            int ringOffset,
            int endOffset,
            int entrySize,
            int countOffset,
            int sumBytes,
            int valueType,
            boolean keepsNulls,
            boolean sizeOnly,
            boolean isCountBoundedBySize
    ) {
        this.kernel = kernel;
        this.isBounded = lo != Long.MIN_VALUE;
        this.includesCurrent = hi == 0;
        this.ringOffset = ringOffset;
        this.endOffset = endOffset;
        this.entrySize = entrySize;
        this.countOffset = countOffset;
        this.sumOffset = countOffset - sumBytes;
        this.valueType = valueType;
        this.valueWidth = valueType != ColumnType.UNDEFINED ? ColumnType.sizeOf(valueType) : 0;
        this.keepsNulls = keepsNulls;
        this.sizeOnly = sizeOnly;
        this.isCountBoundedBySize = isCountBoundedBySize;
    }

    @Override
    public void accept(long timestamp) {
        Unsafe.putLong(append(restoreState, restoredRows++, timestamp, restoreHeap), COUNT_VALUE_BITS);
    }

    @Override
    public void accept(long timestamp, long valueBits) {
        // Accumulators validate contributing values. Positional bindings restore the rows present on the page.
        if (!keepsNulls && valueType == ColumnType.DOUBLE && !Numbers.isFinite(Double.longBitsToDouble(valueBits))) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("live view checkpoint avg RANGE ring value is not finite");
        }
        if (!keepsNulls && (valueType == ColumnType.DECIMAL8 && valueBits == Decimals.DECIMAL8_NULL
                || valueType == ColumnType.DECIMAL16 && valueBits == Decimals.DECIMAL16_NULL
                || valueType == ColumnType.DECIMAL32 && valueBits == Decimals.DECIMAL32_NULL
                || valueType == ColumnType.DECIMAL64 && valueBits == Decimals.DECIMAL64_NULL)) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("live view checkpoint decimal RANGE ring value is null");
        }
        final long value = append(restoreState, restoredRows++, timestamp, restoreHeap);
        switch (valueType) {
            case ColumnType.DECIMAL8 -> Unsafe.putByte(value, (byte) valueBits);
            case ColumnType.DECIMAL16 -> Unsafe.putShort(value, (short) valueBits);
            case ColumnType.DECIMAL32 -> Unsafe.putInt(value, (int) valueBits);
            default -> Unsafe.putLong(value, valueBits);
        }
    }

    @Override
    public void accept(long timestamp, long hi, long lo) {
        if (!keepsNulls && Decimal128.isNull(hi, lo)) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("live view checkpoint decimal RANGE ring value is null");
        }
        final long value = append(restoreState, restoredRows++, timestamp, restoreHeap);
        Unsafe.putLong(value, hi);
        Unsafe.putLong(value + 8, lo);
    }

    @Override
    public void accept(long timestamp, long hh, long hl, long lh, long ll) {
        if (!keepsNulls && Decimal256.isNull(hh, hl, lh, ll)) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("live view checkpoint decimal RANGE ring value is null");
        }
        final long value = append(restoreState, restoredRows++, timestamp, restoreHeap);
        Unsafe.putLong(value, hh);
        Unsafe.putLong(value + 8, hl);
        Unsafe.putLong(value + 16, lh);
        Unsafe.putLong(value + 24, ll);
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long ring = state + ringOffset;
        final long base = first(state);
        final long end = Unsafe.getLong(state + endOffset);
        for (int off = sumOffset; off < countOffset; off += Long.BYTES) {
            sink.putLong(Unsafe.getLong(state + off));
        }
        if (!sizeOnly) {
            sink.putLong(frameSize(state));
        }
        sink.putLong(end - base);
        for (long i = base; i < end; i++) {
            final long entry = WindowRing.addressOf(ring, entrySize, i);
            sink.putLong(Unsafe.getLong(entry));
            final long value = entry + Long.BYTES;
            LiveViewKernelCheckpointWords.freezeValue(sink, value, valueWidth);
        }
    }

    @Override
    public boolean isDirtyTracked() {
        return true;
    }

    @Override
    public void relocate(long source, long target, GroupByAllocator heap) {
        final long ring = source + ringOffset;
        final long base = first(source);
        final long end = Unsafe.getLong(source + endOffset);
        kernel.initialize(target);
        for (long i = base; i < end; i++) {
            final long entry = WindowRing.addressOf(ring, entrySize, i);
            final long targetValue = append(target, i - base, Unsafe.getLong(entry), heap);
            WindowValues.copy(valueWidth == 0 ? Double.BYTES : valueWidth, entry + Long.BYTES, targetValue);
        }
        for (int off = 0; off < countOffset; off += Long.BYTES) {
            Unsafe.putLong(target + off, Unsafe.getLong(source + off));
        }
        finish(target, end - base, frameSize(source));
    }

    @Override
    public void reset(long state) {
        for (int off = 0; off < countOffset; off += Long.BYTES) {
            Unsafe.putLong(state + off, 0);
        }
        finish(state, 0, 0);
        WindowRing.rewind(state + ringOffset, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        kernel.initialize(state);
        for (int off = sumOffset; off < countOffset; off += Long.BYTES) {
            Unsafe.putLong(state + off, source.getLong(offset));
            offset += Long.BYTES;
        }
        extendSum(state);
        final long count = source.getLong(offset);
        offset += Long.BYTES;
        final long size;
        if (sizeOnly) {
            size = count;
        } else {
            size = source.getLong(offset);
            offset += Long.BYTES;
        }
        checkFrameSize(count, size);
        final long entryBytes = Long.BYTES + valueWidth;
        if (size > (source.size() - offset) / entryBytes) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("truncated live view RANGE ring checkpoint");
        }
        for (long i = 0; i < size; i++) {
            final long ts = source.getLong(offset);
            offset += Long.BYTES;
            final long value = append(state, i, ts, heap);
            if (valueWidth == 0) {
                Unsafe.putLong(value, COUNT_VALUE_BITS);
            } else {
                LiveViewKernelCheckpointWords.restoreValue(source, offset, value, valueWidth);
            }
            offset += valueWidth;
        }
        finish(state, size, count);
        return offset;
    }

    @Override
    public void freezeRing(LiveViewCheckpointRingStateSink sink, long state) {
        final long ring = state + ringOffset;
        final long end = Unsafe.getLong(state + endOffset);
        final long count = frameSize(state);
        final long sum = state + sumOffset;
        switch (countOffset - sumOffset) {
            case 0 ->
                    sink.putScalarState(valueType == ColumnType.DOUBLE ? Double.doubleToRawLongBits(Double.NaN) : 0, count);
            case 8 -> sink.putScalarState(Unsafe.getLong(sum), count);
            case 16 -> sink.putScalarState(Unsafe.getLong(sum), Unsafe.getLong(sum + 8), count);
            default ->
                    sink.putScalarState(Unsafe.getLong(sum), Unsafe.getLong(sum + 8), Unsafe.getLong(sum + 16), Unsafe.getLong(sum + 24), count);
        }
        for (long i = first(state); i < end; i++) {
            final long entry = WindowRing.addressOf(ring, entrySize, i);
            final long ts = Unsafe.getLong(entry);
            final long value = entry + Long.BYTES;
            LiveViewKernelCheckpointWords.freezeRangeRow(sink, ts, value, valueWidth);
        }
    }

    @Override
    public void restoreRing(LiveViewCheckpointRingStateSource source, long state, GroupByAllocator heap) {
        final long size = source.getRowCount();
        final long count = sizeOnly ? size : source.getFrameSize();
        checkFrameSize(count, size);
        kernel.initialize(state);
        restoredRows = 0;
        restoreState = state;
        restoreHeap = heap;
        try {
            switch (valueWidth) {
                case 0 -> source.forEachTimestamp(this);
                case 16 -> source.forEachRow((LiveViewCheckpointRingStateSource.Decimal128RowConsumer) this);
                case 32 -> source.forEachRow((LiveViewCheckpointRingStateSource.Decimal256RowConsumer) this);
                default -> source.forEachRow((LiveViewCheckpointRingStateSource.RowConsumer) this);
            }
            if (restoredRows != size) {
                throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                        .put("live view aggregate RANGE ring row count mismatch");
            }
            for (int off = sumOffset; off < countOffset; off += Long.BYTES) {
                Unsafe.putLong(state + off, source.getScalarWord((off - sumOffset) / Long.BYTES));
            }
            extendSum(state);
            finish(state, size, count);
        } finally {
            restoreHeap = null;
            restoreState = 0;
        }
    }

    private void checkFrameSize(long count, long size) {
        if (count < 0 || size < 0 || isCountBoundedBySize && count > size || isBounded && includesCurrent && count != size) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("live view aggregate RANGE ring frame size mismatch");
        }
    }

    private long append(long state, long position, long timestamp, GroupByAllocator heap) {
        final long entry = WindowRing.append(state + ringOffset, heap, entrySize, position);
        Unsafe.putLong(entry, timestamp);
        return entry + Long.BYTES;
    }

    private void extendSum(long state) {
        // The DECIMAL kernel keeps its sum in four limbs. The legacy binding can store a narrower signed sum.
        for (int off = 0; off < sumOffset; off += Long.BYTES) {
            Unsafe.putLong(state + off, Unsafe.getLong(state + sumOffset) >> 63);
        }
    }

    long first(long state) {
        return WindowRing.baseOf(state + ringOffset);
    }

    abstract void finish(long state, long size, long count);

    abstract long frameSize(long state);

    static final class Aggregate extends LiveViewKernelCheckpointRange {
        private final int frameEndOffset;
        private final int rowOffset;

        Aggregate(WindowFrameKernels.Accumulate kernel, boolean hasValues) {
            this(kernel, kernel.rowOffset, kernel.ringOffset, kernel.endOffset, kernel.frameEndOffset, hasValues ? Double.BYTES : 0,
                    hasValues ? ColumnType.DOUBLE : ColumnType.UNDEFINED);
        }

        Aggregate(WindowDecimalKernels.Accumulate kernel) {
            this(kernel, WindowDecimalKernels.Accumulate.ROW, WindowDecimalKernels.Accumulate.RING, WindowDecimalKernels.Accumulate.END,
                    WindowDecimalKernels.Accumulate.FRAME_END, kernel.sumBytes(), kernel.inputTag);
        }

        private Aggregate(WindowFrameKernels.Frame kernel, int rowOffset, int ringOffset, int endOffset, int frameEndOffset, int sumBytes, int valueType) {
            // The accumulator ring allocates at least one word per value, including COUNT's implicit 1.0.
            super(kernel, kernel.lo, kernel.hi, ringOffset, endOffset,
                    Long.BYTES + (valueType == ColumnType.UNDEFINED ? Long.BYTES : Math.max(Long.BYTES, ColumnType.sizeOf(valueType))),
                    rowOffset - Long.BYTES, sumBytes, valueType, false, false, kernel.lo != Long.MIN_VALUE);
            this.rowOffset = rowOffset;
            this.frameEndOffset = frameEndOffset;
        }

        @Override
        void finish(long state, long size, long count) {
            Unsafe.putLong(state + countOffset, count);
            // Only a new key assigns its first value. A restored partition adds to its scalar even with an empty ring.
            Unsafe.putLong(state + rowOffset, Math.max(1, size));
            Unsafe.putLong(state + endOffset, size);
            Unsafe.putLong(state + frameEndOffset, isBounded ? count : 0);
        }

        @Override
        long frameSize(long state) {
            return Unsafe.getLong(state + countOffset);
        }
    }

    static final class Positional extends LiveViewKernelCheckpointRange {
        private final boolean firstIgnoresNulls;

        Positional(WindowValueKernels.Value kernel) {
            super(kernel, kernel.lo, kernel.hi, WindowValueKernels.RING, WindowValueKernels.COUNT, kernel.entrySize,
                    0, 0, kernel.tag, true, kernel.keepsLatestRangeRow || kernel.isIgnoreNulls, true);
            this.firstIgnoresNulls = kernel.isIgnoreNulls;
        }

        @Override
        long first(long state) {
            // The execution ring can also retain the previous upper cursor when a timestamp gap empties the frame.
            return Unsafe.getLong(state + WindowValueKernels.Value.START);
        }

        @Override
        void finish(long state, long size, long count) {
            Unsafe.putLong(state + WindowValueKernels.COUNT, size);
            Unsafe.putLong(state + WindowValueKernels.Value.START, 0);
            // A size-only page leaves the eligibility of its first row to the next timestamp.
            Unsafe.putLong(state + WindowValueKernels.Value.END, sizeOnly ? -1 : count - 1);
            if (firstIgnoresNulls) {
                Unsafe.putLong(state + WindowValueKernels.Value.POSITION, 0);
            }
        }

        @Override
        long frameSize(long state) {
            final long end = sizeOnly || includesCurrent ? Unsafe.getLong(state + WindowValueKernels.COUNT) : Unsafe.getLong(state + WindowValueKernels.Value.END) + 1;
            return Math.max(0, end - first(state));
        }
    }
}
