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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.cairo.ColumnType;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;

/**
 * The value families: first_value(x), last_value(x) and nth_value(x, n), the value of the first, the last or the n-th
 * row of the row's frame, see {@link WindowFrame}; NULL for a frame without that row. With IGNORE NULLS, first_value()
 * and last_value() take the first or the last row of the frame whose value is not NULL. A frame's start and end only
 * move forward from row to row, so each kernel finds them, and the first and last rows that are not NULL, with
 * pointers that pass each row once.
 * <p>
 * A partition keeps its rows from the frame's start on in a ring, with the entry of each row's timestamp for a RANGE
 * frame; a frame from UNBOUNDED PRECEDING keeps the value the family reads of it instead.
 */
final class WindowValueKernels {
    // Streamed value and offset kernels that retain prior rows start with this count and ring.
    static final int COUNT = 0;
    static final int RING = COUNT + Long.BYTES;
    static final int FIRST = 0;
    static final int LAST = 1;
    static final int NTH = 2;

    private WindowValueKernels() {
    }

    /**
     * LAST_VALUE reads the row itself whenever its frame includes that row and respects NULLs.
     */
    static boolean isCurrentLastValue(WindowFrame frame) {
        return !frame.isGroups() && !frame.isGenericRange()
                && frame.exclusion == NativeWindow.EXCLUSION_NO_OTHERS
                && frame.hiKind == NativeWindow.BOUND_CURRENT_ROW
                && frame.hi == 0 && !frame.isEmpty() && !frame.isExcludingCurrent && !frame.isIgnoreNulls;
    }

    /**
     * Whether the kernel of family {@code kind} streams {@code frame}: a frame without rows, or one that ends at the
     * current row or before it, and so reads no row after it, but one that excludes the current row from the whole
     * partition; and first_value() of the whole partition, the partition's first row.
     */
    static boolean isStreamable(int kind, WindowFrame frame) {
        if (frame.isEmpty()) {
            return true;
        }
        if (kind == NTH && frame.isIgnoreNulls) {
            return false;
        }
        if (frame.isGroups() || frame.isGenericRange()
                || frame.exclusion != NativeWindow.EXCLUSION_NO_OTHERS || frame.isExcludingCurrent) {
            return false;
        }
        if (kind == FIRST && !frame.isIgnoreNulls && frame.isUnexcludedWhole()) {
            return true;
        }
        return frame.loKind != NativeWindow.BOUND_FOLLOWING
                && frame.hiKind != NativeWindow.BOUND_FOLLOWING
                && frame.hiKind != NativeWindow.BOUND_UNBOUNDED_FOLLOWING
                && frame.hi <= 0;
    }

    /**
     * The kernel of family {@code kind} over values of {@code type} in {@code frame}, with {@code n} the row nth_value()
     * reads.
     */
    static WindowKernel of(int kind, int type, WindowFrame frame, long n, boolean isPartitioned) {
        if (kind == LAST && isDelayedLastValue(frame)) {
            // The last row in this frame is always the row -hi positions back.
            return new WindowLagKernel(type, -frame.hi);
        }
        if ((kind == FIRST || kind == NTH) && isRunningValue(frame)) {
            return new RunningValue(kind, type, frame, kind == NTH ? n : 1);
        }
        if (frame.isIgnoreNulls && (kind == FIRST || kind == LAST) && frame.isPrecedingRange()) {
            return new NonNullRange(kind, type, frame, isPartitioned);
        }
        if ((kind == FIRST || kind == NTH) && !frame.isIgnoreNulls && frame.isRange && frame.lo == Long.MIN_VALUE && frame.hi < 0) {
            return new AnchoredOrdinalRange(kind, type, frame, kind == FIRST ? 1 : n);
        }
        return new Value(kind, type, frame, n);
    }

    static boolean isDelayedLastValue(WindowFrame frame) {
        return !frame.isRange && !frame.isIgnoreNulls && !frame.isExcludingCurrent
                && frame.hi < 0 && frame.hi >= -Integer.MAX_VALUE && frame.lo <= frame.hi;
    }

    static boolean isRunningValue(WindowFrame frame) {
        return frame.lo == Long.MIN_VALUE && frame.hi == 0;
    }

    // IGNORE NULLS keeps contributing timestamp/value pairs. LAST only needs its newest eligible contributor.
    static final class NonNullRange extends Value {
        private final boolean isLast;
        private final boolean isPartitioned;
        private RuntimeException failure;

        NonNullRange(int kind, int type, WindowFrame frame, boolean isPartitioned) {
            super(kind, type, frame, 0);
            this.isLast = kind == LAST;
            this.isPartitioned = isPartitioned;
        }

        @Override
        public void initialize(long state) {
            super.initialize(state);
            // A restored empty partition has already received a row. A newly created one has not.
            Unsafe.putLong(state + POSITION, -1);
        }

        @Override
        public void raise() {
            final RuntimeException error = failure;
            failure = null;
            throw error;
        }

        @Override
        public void release() {
            failure = null;
        }

        @Override
        public int stream(Batch batch, long output) {
            if (batch.rowValue != null) {
                return streamOnCapture(batch, output);
            }
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + RING;
                final long timestamp = Unsafe.getLong(batch.timestamps + ((long) i << 3));
                final long offset = (long) i << shift;
                final long value = batch.values + offset;
                long end = Unsafe.getLong(state + COUNT);
                long first = WindowRing.baseOf(ring);
                while (lo != Long.MIN_VALUE && first < end && WindowFrameKernels.isRangeTooOld(timestamp, Unsafe.getLong(WindowRing.addressOf(ring, entrySize, first)), -lo)) {
                    first++;
                }
                WindowRing.dropBefore(ring, first);
                if (!WindowValues.isNull(tag, value) && (isLast || lo != Long.MIN_VALUE || end == first)) {
                    final long entry = WindowRing.append(ring, batch.heap, entrySize, end++);
                    Unsafe.putLong(entry, timestamp);
                    WindowValues.copy(width, value, entry + Long.BYTES);
                }
                if (isLast) {
                    while (first + 1 < end && WindowFrameKernels.isRangeUnboundedEntered(timestamp, Unsafe.getLong(WindowRing.addressOf(ring, entrySize, first + 1)), -hi)) {
                        first++;
                    }
                    WindowRing.dropBefore(ring, first);
                }
                final long target = output + offset;
                final long entry = first < end ? WindowRing.addressOf(ring, entrySize, first) : 0;
                if (entry != 0 && (hi == 0 || WindowFrameKernels.isRangeUnboundedEntered(timestamp, Unsafe.getLong(entry), -hi))) {
                    WindowValues.copy(width, entry + Long.BYTES, target);
                } else if (!isLast && hi == 0 && (!isPartitioned || Unsafe.getLong(state + POSITION) >= 0)) {
                    // For an existing key, the current-row binding returns the input's raw bits when its ring has no answer.
                    WindowValues.copy(width, value, target);
                } else {
                    WindowValues.putNull(tag, target);
                }
                Unsafe.putLong(state + COUNT, end);
                Unsafe.putLong(state + START, first);
                Unsafe.putLong(state + POSITION, 0);
            }
            return batch.count;
        }

        @Override
        long firstSearchEnd(long end, long row) {
            return hi == 0 && (!isPartitioned || row > 0) ? end - 1 : end;
        }

        boolean isSingleCapture() {
            return !isLast && lo == Long.MIN_VALUE;
        }

        /**
         * Evaluates arg(0) lazily for unbounded-lo FIRST_VALUE IGNORE NULLS until the partition captures its first
         * non-NULL value, matching legacy's {@code if (!frameLoBounded && size > 0)} early return.
         */
        private int streamOnCapture(Batch batch, long output) {
            assert isSingleCapture();
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + RING;
                final long timestamp = Unsafe.getLong(batch.timestamps + ((long) i << 3));
                long end = Unsafe.getLong(state + COUNT);
                final long first = WindowRing.baseOf(ring);
                if (end == first) {
                    final long captured = state + VALUE;
                    try {
                        batch.rowValue.write(batch.inputLo + i, captured);
                    } catch (RuntimeException error) {
                        BatchOperator.checkRowError(error);
                        failure = error;
                        return i;
                    }
                    if (!WindowValues.isNull(tag, captured)) {
                        final long entry = WindowRing.append(ring, batch.heap, entrySize, end++);
                        Unsafe.putLong(entry, timestamp);
                        WindowValues.copy(width, captured, entry + Long.BYTES);
                    }
                }
                final long target = output + ((long) i << shift);
                final long entry = first < end ? WindowRing.addressOf(ring, entrySize, first) : 0;
                if (entry != 0 && WindowFrameKernels.isRangeUnboundedEntered(timestamp, Unsafe.getLong(entry), -hi)) {
                    WindowValues.copy(width, entry + Long.BYTES, target);
                } else {
                    WindowValues.putNull(tag, target);
                }
                Unsafe.putLong(state + COUNT, end);
                Unsafe.putLong(state + START, first);
                Unsafe.putLong(state + POSITION, 0);
            }
            return batch.count;
        }
    }

    // Capture the requested ordinal once. FIRST_VALUE IGNORE NULLS waits for the first eligible row.
    static final class RunningValue extends Value {
        static final int SEEN = 0;
        static final int CAPTURED_VALUE = Long.BYTES;
        private RuntimeException failure;

        RunningValue(int kind, int type, WindowFrame frame, long n) {
            super(kind, type, frame, n);
        }

        @Override
        public void initialize(long state) {
            Unsafe.putLong(state + SEEN, 0);
            WindowValues.putNull(tag, state + CAPTURED_VALUE);
        }

        @Override
        public void raise() {
            final RuntimeException error = failure;
            failure = null;
            throw error;
        }

        @Override
        public void release() {
            failure = null;
        }

        @Override
        public int stateSize() {
            return CAPTURED_VALUE + ((width + 7) & ~7);
        }

        @Override
        public int stream(Batch batch, long output) {
            if (batch.rowValue != null) {
                return streamOnCapture(batch, output);
            }
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long offset = (long) i << shift;
                final long seen = Unsafe.getLong(state + SEEN);
                if (seen < n) {
                    final long value = batch.values + offset;
                    if (isIgnoreNulls && WindowValues.isNull(tag, value)) {
                        // An anchor reset clears the flag. Its first NULL row replaces the prior bucket's payload.
                        WindowValues.putNull(tag, state + CAPTURED_VALUE);
                    } else {
                        Unsafe.putLong(state + SEEN, seen + 1);
                        if (seen + 1 == n) {
                            WindowValues.copy(width, value, state + CAPTURED_VALUE);
                        }
                    }
                }
                WindowValues.copy(width, state + CAPTURED_VALUE, output + offset);
            }
            return batch.count;
        }

        private boolean captureRow(WindowRowValue value, int row, long state, long output) {
            final long captured = state + CAPTURED_VALUE;
            final long seen = Unsafe.getLong(state + SEEN);
            try {
                if (seen < n) {
                    if (seen + 1 == n) {
                        value.write(row, captured);
                        if (isIgnoreNulls && WindowValues.isNull(tag, captured)) {
                            WindowValues.putNull(tag, captured);
                        } else {
                            Unsafe.putLong(state + SEEN, n);
                        }
                    } else {
                        Unsafe.putLong(state + SEEN, seen + 1);
                    }
                }
            } catch (RuntimeException error) {
                BatchOperator.checkRowError(error);
                failure = error;
                return false;
            }
            WindowValues.copy(width, captured, output);
            return true;
        }

        private int streamOnCapture(Batch batch, long output) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                if (!captureRow(batch.rowValue, batch.inputLo + i, state, output + ((long) i << shift))) {
                    return i;
                }
            }
            return batch.count;
        }
    }

    // The checkpoint freezes the entire prefix from this anchor through the row that made the ordinal eligible.
    static final class AnchoredOrdinalRange extends Value {
        private final boolean isFirst;

        AnchoredOrdinalRange(int kind, int type, WindowFrame frame, long n) {
            super(kind, type, frame, n);
            this.isFirst = kind == FIRST;
        }

        @Override
        public int stream(Batch batch, long output) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + RING;
                final long offset = (long) i << shift;
                long end = Unsafe.getLong(state + END);
                if (end < n - 1) {
                    final long size = Unsafe.getLong(state + COUNT);
                    final long timestamp = Unsafe.getLong(batch.timestamps + ((long) i << 3));
                    final long entry = WindowRing.append(ring, batch.heap, entrySize, size);
                    Unsafe.putLong(entry, timestamp);
                    WindowValues.copy(width, batch.values + offset, entry + Long.BYTES);
                    Unsafe.putLong(state + COUNT, size + 1);
                    // FIRST records one eligible row. NTH records every eligible peer, even past its ordinal.
                    end = streamEnd(state, ring, isFirst ? 0 : size, timestamp);
                }
                writeStreamed(ring, end >= n - 1, n - 1, output + offset);
            }
            return batch.count;
        }
    }

    static class Value implements WindowKernel {
        // the first row of a RANGE frame
        static final int START = RING + WindowRing.SIZE;
        // the last row whose timestamp ends a RANGE frame
        static final int END = START + Long.BYTES;
        // the last row last_value() IGNORE NULLS searched
        static final int SCANNED = END + Long.BYTES;
        // a row the family reads: the first row that is not NULL, from the frame's start, or the last one up to its end
        static final int POSITION = SCANNED + Long.BYTES;
        // The kept value, or the next cached result in the bounded LAST IGNORE NULLS checkpoint.
        static final int VALUE = POSITION + Long.BYTES;
        final int entrySize;
        final long hi;
        final boolean isIgnoreNulls;
        final boolean keepsLatestRangeRow;
        final boolean keepsLastRowsCache;
        private final boolean isRange;
        private final boolean isCurrentValue;
        private final int kind;
        final long lo;
        final long n;
        // the rows a streamed ROWS frame reads back from the current one, the current one included
        private final long rows;
        final int shift;
        final int tag;
        final int width;
        private final WindowFrame frame;

        private Value(int kind, int type, WindowFrame frame, long n) {
            this.kind = kind;
            this.isCurrentValue = kind == LAST && isCurrentLastValue(frame);
            this.frame = frame;
            this.n = n;
            this.tag = ColumnType.tagOf(type);
            this.width = WindowValues.widthOf(type);
            this.shift = ColumnType.pow2SizeOf(type);
            this.isIgnoreNulls = frame.isIgnoreNulls;
            // a RANGE frame from UNBOUNDED PRECEDING to the current row holds the rows a ROWS frame does
            this.isRange = frame.isCountingTime();
            this.keepsLatestRangeRow = kind == LAST && isRange && frame.hi < 0 && !isIgnoreNulls;
            this.keepsLastRowsCache = kind == LAST && frame.isIgnoreNulls && frame.isBoundedPrecedingRows();
            this.lo = frame.lo;
            this.hi = frame.hi;
            this.entrySize = isRange ? Long.BYTES + width : width;
            this.rows = lo == Long.MIN_VALUE ? (hi == Long.MAX_VALUE ? 1 : 1 - hi) : 1 - lo;
        }

        @Override
        public void initialize(long state) {
            if (stateSize() == 0) {
                return;
            }
            Unsafe.putLong(state + COUNT, 0);
            WindowRing.initialize(state + RING);
            Unsafe.putLong(state + START, 0);
            Unsafe.putLong(state + END, -1);
            Unsafe.putLong(state + SCANNED, -1);
            Unsafe.putLong(state + POSITION, kind == FIRST && lo != Long.MIN_VALUE ? 0 : -1);
            if (keepsLastRowsCache) {
                WindowValues.putNull(tag, state + VALUE);
            }
        }

        @Override
        public boolean readsTimestamps() {
            return isRange && !isCurrentValue;
        }

        @Override
        public int stateSize() {
            return isCurrentValue || frame.isEmpty() ? 0 : VALUE + ((width + 7) & ~7);
        }

        @Override
        public int stream(Batch batch, long output) {
            if (isCurrentValue) {
                Unsafe.copyMemory(batch.values, output, (long) batch.count << shift);
                return batch.count;
            }
            if (frame.isEmpty()) {
                for (int i = 0; i < batch.count; i++) {
                    WindowValues.putNull(tag, output + ((long) i << shift));
                }
                return batch.count;
            }
            assert isStreamable(kind, frame);
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + RING;
                final long row = Unsafe.getLong(state + COUNT);
                final long value = batch.values + ((long) i << shift);
                final long entry = WindowRing.append(ring, batch.heap, entrySize, row);
                final long timestamp = isRange ? Unsafe.getLong(batch.timestamps + ((long) i << 3)) : 0;
                if (isRange) {
                    Unsafe.putLong(entry, timestamp);
                    WindowValues.copy(width, value, entry + Long.BYTES);
                } else {
                    WindowValues.copy(width, value, entry);
                }
                if (lo == Long.MIN_VALUE) {
                    keepUnboundedValue(state, row, value);
                }
                final long start;
                final long end;
                if (isRange) {
                    start = lo == Long.MIN_VALUE ? 0 : streamStart(state, ring, timestamp);
                    end = hi == 0 ? row : streamEnd(state, ring, row, timestamp);
                } else {
                    start = lo == Long.MIN_VALUE ? 0 : Math.max(0, row + lo);
                    end = hi == Long.MAX_VALUE ? row : row + hi;
                }
                final long target = output + ((long) i << shift);
                switch (kind) {
                    case FIRST -> {
                        if (lo == Long.MIN_VALUE) {
                            final long first = isIgnoreNulls ? Unsafe.getLong(state + POSITION) : 0;
                            writeKept(state, first >= 0 && first <= end && end >= 0, target);
                        } else if (isIgnoreNulls) {
                            long first = Math.max(Unsafe.getLong(state + POSITION), start);
                            final long searchEnd = firstSearchEnd(end, row);
                            while (first <= searchEnd && WindowValues.isNull(tag, streamValue(ring, first))) {
                                first++;
                            }
                            Unsafe.putLong(state + POSITION, first);
                            writeStreamed(ring, first <= end, first, target);
                        } else {
                            writeStreamed(ring, start <= end, start, target);
                        }
                    }
                    case LAST -> {
                        if (isIgnoreNulls) {
                            scanLast(state, ring, end);
                            final long last = Unsafe.getLong(state + POSITION);
                            final boolean present = last >= 0 && last >= start;
                            if (keepsLastRowsCache) {
                                writeStreamed(ring, present, last, target);
                                // Legacy invalidates the next cached result by value when overwriting its oldest slot.
                                final long evicted = row + lo;
                                if (!present || evicted >= 0 && sameValue(streamValue(ring, evicted), target)) {
                                    WindowValues.putNull(tag, state + VALUE);
                                } else {
                                    WindowValues.copy(width, target, state + VALUE);
                                }
                            } else {
                                writeKept(state, present, target);
                            }
                        } else {
                            writeStreamed(ring, start <= end, end, target);
                        }
                    }
                    default -> {
                        if (lo == Long.MIN_VALUE) {
                            writeKept(state, n - 1 <= end, target);
                        } else {
                            writeStreamed(ring, start + n - 1 <= end, start + n - 1, target);
                        }
                    }
                }
                Unsafe.putLong(state + COUNT, row + 1);
                if (keepsLatestRangeRow) {
                    // Only the newest eligible row and the rows still ahead of the upper bound can be read again.
                    final long first = Math.max(start, end);
                    Unsafe.putLong(state + START, first);
                    WindowRing.dropBefore(ring, first);
                } else {
                    WindowRing.dropBefore(ring, isRange ? Math.min(lo == Long.MIN_VALUE ? Long.MAX_VALUE : start, Math.max(end, 0)) : Math.max(0, row + 2 - rows));
                }
            }
            return batch.count;
        }

        long firstSearchEnd(long end, long row) {
            // A bounded ROWS FIRST IGNORE scan falls back to the raw current DOUBLE, including infinity.
            return tag == ColumnType.DOUBLE && !isRange && lo != Long.MIN_VALUE && hi == 0 ? end - 1 : end;
        }

        /**
         * Keeps the values of the rows a frame from UNBOUNDED PRECEDING reads, which its ring does not keep: its first
         * row's, its first row's that is not NULL, or its n-th row's.
         */
        private void keepUnboundedValue(long state, long row, long value) {
            switch (kind) {
                case FIRST -> {
                    if (isIgnoreNulls ? Unsafe.getLong(state + POSITION) < 0 && !WindowValues.isNull(tag, value) : row == 0) {
                        Unsafe.putLong(state + POSITION, row);
                        WindowValues.copy(width, value, state + VALUE);
                    }
                }
                case NTH -> {
                    if (row == n - 1) {
                        WindowValues.copy(width, value, state + VALUE);
                    }
                }
            }
        }

        private boolean sameValue(long left, long right) {
            return tag == ColumnType.DOUBLE ? Unsafe.getDouble(left) == Unsafe.getDouble(right) : Vect.memeq(left, right, width);
        }

        /**
         * Searches the rows of the partition's ring up to {@code end}, which it did not search yet, for the last that is
         * not NULL, whose value it keeps.
         */
        private void scanLast(long state, long ring, long end) {
            long scanned = Unsafe.getLong(state + SCANNED);
            while (scanned < end) {
                scanned++;
                final long value = streamValue(ring, scanned);
                if (!WindowValues.isNull(tag, value)) {
                    Unsafe.putLong(state + POSITION, scanned);
                    if (!keepsLastRowsCache) {
                        WindowValues.copy(width, value, state + VALUE);
                    }
                }
            }
            Unsafe.putLong(state + SCANNED, scanned);
        }

        /**
         * The last row up to the current one whose timestamp is at least the frame's end bound before the current row's.
         */
        final long streamEnd(long state, long ring, long row, long timestamp) {
            long end = Unsafe.getLong(state + END);
            while (end < row && WindowFrameKernels.isRangeUnboundedEntered(timestamp, Unsafe.getLong(WindowRing.addressOf(ring, entrySize, end + 1)), -hi)) {
                end++;
            }
            Unsafe.putLong(state + END, end);
            return end;
        }

        /**
         * The first row whose timestamp is at most the frame's start bound before the current row's.
         */
        private long streamStart(long state, long ring, long timestamp) {
            long start = Unsafe.getLong(state + START);
            while (WindowFrameKernels.isRangeTooOld(timestamp, Unsafe.getLong(WindowRing.addressOf(ring, entrySize, start)), -lo)) {
                start++;
            }
            Unsafe.putLong(state + START, start);
            return start;
        }

        private long streamValue(long ring, long position) {
            final long entry = WindowRing.addressOf(ring, entrySize, position);
            return isRange ? entry + Long.BYTES : entry;
        }

        private void writeKept(long state, boolean isRead, long target) {
            if (isRead) {
                WindowValues.copy(width, state + VALUE, target);
            } else {
                WindowValues.putNull(tag, target);
            }
        }

        final void writeStreamed(long ring, boolean isRead, long position, long target) {
            if (isRead) {
                WindowValues.copy(width, streamValue(ring, position), target);
            } else {
                WindowValues.putNull(tag, target);
            }
        }
    }
}
