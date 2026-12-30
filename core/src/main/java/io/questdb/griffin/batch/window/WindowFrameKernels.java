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
import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.engine.functions.window.AbstractBivariateStatWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.AbstractStdDevDoubleWindowFunctionFactory;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The frame aggregates of windows over DOUBLE values: sum(), avg(), ksum(), count(), the moments (variance, var_pop,
 * var_samp, stddev, stddev_pop, stddev_samp), the covariances and corr() over (y, x) pairs, and min() and max() over
 * DOUBLE, LONG, DATE, TIMESTAMP and DECIMAL values. Each kernel evaluates the frame shapes legacy's classes of the family
 * evaluate, with their arithmetic in their order, see {@link WindowFrame}:
 * <ul>
 *     <li>a frame without rows: NULL, and 0 for count();</li>
 *     <li>{@code ROWS BETWEEN CURRENT ROW AND CURRENT ROW}: the current row's value, which passes infinities on;</li>
 *     <li>a running frame, from UNBOUNDED PRECEDING to the current row, ROWS or RANGE: a running state;</li>
 *     <li>a sliding ROWS frame: the value entering the frame is added, the result written, then the value leaving it
 *     subtracted; a sliding RANGE frame: the values too old leave first, then those that enter are added.</li>
 * </ul>
 * A value that is NULL, or a DOUBLE that is not finite, contributes nothing. The current row's value that the first
 * row of a partition adds to a sliding frame sets the state where legacy's partitioned classes set it, which keeps the
 * sign of a -0.0 that 0.0 plus it loses. The moments and the covariances keep Welford's state in running frames and
 * sums of powers in sliding ones, as legacy.
 */
final class WindowFrameKernels {
    static final int AVG = 0;
    static final int CORR = 1;
    static final int COUNT = 2;
    static final int COVAR_POP = 3;
    static final int COVAR_SAMP = 4;
    static final int KSUM = 5;
    static final int STDDEV_POP = 6;
    static final int STDDEV_SAMP = 7;
    static final int SUM = 8;
    static final int VAR_POP = 9;
    static final int VAR_SAMP = 10;
    // the frame shapes, see the class comment
    static final int CURRENT = 0;
    static final int EMPTY = 1;
    static final int RANGE = 2;
    static final int ROWS = 3;
    static final int RUNNING = 4;

    private WindowFrameKernels() {
    }

    /**
     * The kernel of family {@code op} over values of {@code type} in {@code frame}: DOUBLE values, those of any type
     * count() reads, or {@link ColumnType#UNDEFINED} for count(*). {@code isPartitioned}: the window has a PARTITION
     * BY.
     */
    static WindowKernel aggregate(int op, int type, WindowFrame frame, boolean isPartitioned) {
        if (op == COUNT && type == ColumnType.UNDEFINED) {
            if (shapeOf(frame) == RUNNING) {
                return new WindowRankingKernels.RowNumber();
            }
            if (frame.isPrecedingRows()) {
                return new CountStarRows(frame);
            }
        }
        return new Accumulate(op, type, frame, isPartitioned);
    }

    /**
     * The kernel of max(), or of min() unless {@code isMax}, over values of {@code type} in {@code frame}.
     */
    static WindowKernel extremum(boolean isMax, int type, WindowFrame frame) {
        return new Extremum(isMax, type, frame);
    }

    /**
     * Bounded preceding ROWS max() or min() for live views, matching legacy's fixed ring, monotonic deque,
     * and value-equality eviction with a single contiguous slab per partition.
     */
    static WindowKernel liveViewRowsExtremum(boolean isMax, int type, WindowFrame frame) {
        return new LiveViewRowsExtremum(isMax, type, frame);
    }

    /**
     * Whether a frame aggregate streams {@code frame}: a frame that reads no row after the current one, as legacy
     * streams it, but a frame of the whole partition. The kernels here take no other frame.
     */
    static boolean isStreamable(WindowFrame frame) {
        if (frame.isEmpty()) {
            return true;
        }
        if (frame.isGroups() || frame.isGenericRange() || frame.exclusion != NativeWindow.EXCLUSION_NO_OTHERS) {
            return false;
        }
        return !frame.isWhole()
                && frame.loKind != NativeWindow.BOUND_FOLLOWING
                && frame.hiKind != NativeWindow.BOUND_FOLLOWING
                && frame.hiKind != NativeWindow.BOUND_UNBOUNDED_FOLLOWING
                && frame.hi <= 0;
    }

    private static int shapeOf(WindowFrame frame) {
        if (frame.isEmpty()) {
            return EMPTY;
        }
        assert isStreamable(frame);
        if (frame.isCountingTime()) {
            return RANGE;
        }
        if (frame.lo == Long.MIN_VALUE && frame.hi == 0) {
            return RUNNING;
        }
        if (frame.lo == 0 && frame.hi == 0) {
            return CURRENT;
        }
        return ROWS;
    }

    /**
     * A kernel over a frame of one of the shapes of the class comment, with its bounds; the frame aggregates of
     * DECIMAL values extend it too, see {@link WindowDecimalKernels}.
     */
    abstract static class Frame implements WindowKernel {
        final long hi;
        final long lo;
        final int shape;

        Frame(WindowFrame frame) {
            this.shape = shapeOf(frame);
            this.lo = frame.lo;
            this.hi = frame.hi;
        }

        @Override
        public boolean readsTimestamps() {
            return shape == RANGE;
        }
    }

    /**
     * A fixed ROWS frame contains a known number of rows at each position in the partition.
     */
    private static final class CountStarRows extends Frame {
        private final long width;

        CountStarRows(WindowFrame frame) {
            super(frame);
            this.width = lo == Long.MIN_VALUE ? Long.MAX_VALUE : hi - lo + 1;
        }

        @Override
        public void initialize(long state) {
            Unsafe.putLong(state, 0);
        }

        @Override
        public int stateSize() {
            return Long.BYTES;
        }

        @Override
        public int stream(Batch batch, long output) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long row = Unsafe.getLong(state) + 1;
                Unsafe.putLong(state, row);
                Unsafe.putLong(output + ((long) i << 3), count(row));
            }
            return batch.count;
        }

        private long count(long row) {
            return Math.clamp(row + hi, 0, width);
        }
    }

    /**
     * The families whose state a value leaves as it entered: sum(), avg(), ksum(), count(), the moments and the
     * covariances. A row's input is one DOUBLE, or a pair of a y and an x for the covariances: count() reads 1.0 for a
     * value that is not NULL and NaN for one that is.
     */
    static final class Accumulate extends Frame implements WindowAccumulatorGroup.Member {
        private static final int READ_COUNT = 0;
        private static final int READ_DOUBLE = 1;
        private static final int READ_STAR = 2;
        private final int accumulatorSize;
        // the bytes of a row's input in a ring: one DOUBLE or a pair
        private final int entrySize;
        private final boolean isBivariate;
        private final boolean isPartitioned;
        private final boolean isSample;
        private final boolean isSqrt;
        // the moments and the covariances keep Welford's state rather than sums of powers
        private final boolean isWelford;
        private final int op;
        private final int read;
        // the offsets of the streaming state: the rows of the partition, its ring, and for a RANGE frame the position
        // after the ring's last entry and the first position the frame does not hold
        final int rowOffset;
        final int ringOffset;
        final int endOffset;
        final int frameEndOffset;
        private final int shift;
        private final int tag;

        Accumulate(int op, int type, WindowFrame frame, boolean isPartitioned) {
            super(frame);
            this.op = op;
            this.tag = ColumnType.tagOf(type);
            this.shift = type == ColumnType.UNDEFINED ? 0 : AggregateArguments.shiftOf(type);
            this.isPartitioned = isPartitioned;
            this.read = op != COUNT ? READ_DOUBLE : type == ColumnType.UNDEFINED ? READ_STAR : READ_COUNT;
            this.isBivariate = op == CORR || op == COVAR_POP || op == COVAR_SAMP;
            this.isSample = op == VAR_SAMP || op == STDDEV_SAMP || op == COVAR_SAMP;
            this.isSqrt = op == STDDEV_POP || op == STDDEV_SAMP;
            this.isWelford = shape == RUNNING;
            this.entrySize = isBivariate ? 2 * Double.BYTES : Double.BYTES;
            this.accumulatorSize = switch (op) {
                case COUNT -> Long.BYTES;
                case AVG, SUM -> 2 * Long.BYTES;
                case CORR, COVAR_POP, COVAR_SAMP -> 6 * Long.BYTES;
                default -> 3 * Long.BYTES;
            };
            this.rowOffset = accumulatorSize;
            this.ringOffset = rowOffset + Long.BYTES;
            this.endOffset = ringOffset + WindowRing.SIZE;
            this.frameEndOffset = endOffset + Long.BYTES;
        }

        @Override
        public void initialize(long state) {
            Vect.memset(state, accumulatorSize, 0);
            if (shape == ROWS || shape == RANGE) {
                Unsafe.putLong(state + rowOffset, 0);
                WindowRing.initialize(state + ringOffset);
                if (shape == RANGE) {
                    Unsafe.putLong(state + endOffset, 0);
                    Unsafe.putLong(state + frameEndOffset, 0);
                }
            }
        }

        @Override
        public int stateSize() {
            return switch (shape) {
                case CURRENT, EMPTY -> 0;
                case RANGE -> frameEndOffset + Long.BYTES;
                case ROWS -> endOffset;
                default -> accumulatorSize;
            };
        }

        @Override
        public int stream(Batch batch, long output) {
            return stream(batch, output, null, 0);
        }

        boolean readsKeyBeforeValue() {
            return read == READ_COUNT || op == SUM || op == AVG || op == KSUM || sharedFamily() == WindowAccumulatorGroup.Family.WELFORD;
        }

        // The four scalar moment results use mean/M2/count. The bivariate results share both means and all
        // three centered sums. Kahan compensation has its own meaning even where its record has the same width.
        @Override
        @Nullable
        public WindowAccumulatorGroup.Family sharedFamily() {
            return switch (op) {
                case AVG, SUM ->
                        shape == RUNNING || shape == ROWS || shape == RANGE ? WindowAccumulatorGroup.Family.SUM_COUNT : null;
                case VAR_POP, VAR_SAMP, STDDEV_POP, STDDEV_SAMP ->
                        shape == RUNNING ? WindowAccumulatorGroup.Family.WELFORD : null;
                case CORR, COVAR_POP, COVAR_SAMP -> shape == RUNNING ? WindowAccumulatorGroup.Family.BIVARIATE : null;
                default -> null;
            };
        }

        @Override
        public int stream(Batch batch, long output, @Nullable WindowAccumulatorGroup group, int projectionLo) {
            switch (shape) {
                case EMPTY -> {
                    for (int i = 0; i < batch.count; i++) {
                        writeEmpty(output + ((long) i << 3));
                    }
                }
                case CURRENT -> {
                    for (int i = 0; i < batch.count; i++) {
                        writeCurrent(batch.values, batch.secondValues, i, output + ((long) i << 3));
                    }
                }
                case RUNNING -> streamRunning(batch, output, group, projectionLo);
                case ROWS -> streamRows(batch, output, group, projectionLo);
                case RANGE -> streamRange(batch, output, group, projectionLo);
                default -> throw new AssertionError(shape);
            }
            return batch.count;
        }

        private void streamRunning(Batch batch, long output, @Nullable WindowAccumulatorGroup group, int projectionLo) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                addInput(state, batch.values, batch.secondValues, i);
                writeResults(state, i, output, group, projectionLo);
            }
        }

        private void add(long state, double v, double x) {
            switch (op) {
                case AVG, SUM -> {
                    Unsafe.putDouble(state, Unsafe.getDouble(state) + v);
                    Unsafe.putLong(state + 8, Unsafe.getLong(state + 8) + 1);
                }
                case COUNT -> Unsafe.putLong(state, Unsafe.getLong(state) + 1);
                case KSUM -> {
                    final double sum = Unsafe.getDouble(state);
                    final double y = v - Unsafe.getDouble(state + 8);
                    final double t = sum + y;
                    Unsafe.putDouble(state + 8, (t - sum) - y);
                    Unsafe.putDouble(state, t);
                    Unsafe.putLong(state + 16, Unsafe.getLong(state + 16) + 1);
                }
                case CORR, COVAR_POP, COVAR_SAMP -> {
                    final long count = Unsafe.getLong(state + 40) + 1;
                    Unsafe.putLong(state + 40, count);
                    if (isWelford) {
                        final double oldMeanX = Unsafe.getDouble(state);
                        final double meanX = oldMeanX + (x - oldMeanX) / count;
                        final double oldMeanY = Unsafe.getDouble(state + 8);
                        final double meanY = oldMeanY + (v - oldMeanY) / count;
                        Unsafe.putDouble(state, meanX);
                        Unsafe.putDouble(state + 8, meanY);
                        Unsafe.putDouble(state + 16, Unsafe.getDouble(state + 16) + (x - meanX) * (x - oldMeanX));
                        Unsafe.putDouble(state + 24, Unsafe.getDouble(state + 24) + (v - meanY) * (v - oldMeanY));
                        Unsafe.putDouble(state + 32, Unsafe.getDouble(state + 32) + (x - meanX) * (v - oldMeanY));
                    } else {
                        Unsafe.putDouble(state, Unsafe.getDouble(state) + x);
                        Unsafe.putDouble(state + 8, Unsafe.getDouble(state + 8) + v);
                        Unsafe.putDouble(state + 16, Unsafe.getDouble(state + 16) + x * x);
                        Unsafe.putDouble(state + 24, Unsafe.getDouble(state + 24) + v * v);
                        Unsafe.putDouble(state + 32, Unsafe.getDouble(state + 32) + x * v);
                    }
                }
                default -> {
                    final long count = Unsafe.getLong(state + 16) + 1;
                    Unsafe.putLong(state + 16, count);
                    if (isWelford) {
                        final double oldMean = Unsafe.getDouble(state);
                        final double mean = oldMean + (v - oldMean) / count;
                        Unsafe.putDouble(state, mean);
                        Unsafe.putDouble(state + 8, Unsafe.getDouble(state + 8) + (v - mean) * (v - oldMean));
                    } else {
                        Unsafe.putDouble(state, Unsafe.getDouble(state) + v);
                        Unsafe.putDouble(state + 8, Unsafe.getDouble(state + 8) + v * v);
                    }
                }
            }
        }

        /**
         * Adds the input of row {@code row} of {@code values}, and of {@code secondValues} for a pair, when it
         * qualifies.
         */
        private void addInput(long state, long values, long secondValues, int row) {
            final double v = input(values, row);
            final double x = isBivariate ? Unsafe.getDouble(secondValues + ((long) row << 3)) : 0;
            if (qualifies(v, x)) {
                add(state, v, x);
            }
        }

        private void assign(long state, double v, double x) {
            switch (op) {
                case AVG, SUM -> {
                    Unsafe.putDouble(state, v);
                    Unsafe.putLong(state + 8, 1);
                }
                case COUNT -> Unsafe.putLong(state, 1);
                case KSUM -> {
                    Unsafe.putDouble(state, v);
                    Unsafe.putDouble(state + 8, 0.0);
                    Unsafe.putLong(state + 16, 1);
                }
                case CORR, COVAR_POP, COVAR_SAMP -> {
                    if (isWelford) {
                        Unsafe.putDouble(state, x);
                        Unsafe.putDouble(state + 8, v);
                        Unsafe.putDouble(state + 16, 0.0);
                        Unsafe.putDouble(state + 24, 0.0);
                        Unsafe.putDouble(state + 32, 0.0);
                    } else {
                        Unsafe.putDouble(state, x);
                        Unsafe.putDouble(state + 8, v);
                        Unsafe.putDouble(state + 16, x * x);
                        Unsafe.putDouble(state + 24, v * v);
                        Unsafe.putDouble(state + 32, x * v);
                    }
                    Unsafe.putLong(state + 40, 1);
                }
                default -> {
                    Unsafe.putDouble(state, v);
                    Unsafe.putDouble(state + 8, isWelford ? 0.0 : v * v);
                    Unsafe.putLong(state + 16, 1);
                }
            }
        }

        /**
         * The input of row {@code row}: its DOUBLE, or for count() 1.0 for a value that is not NULL and NaN for one
         * that is.
         */
        private double input(long values, int row) {
            return switch (read) {
                case READ_DOUBLE -> Unsafe.getDouble(values + ((long) row << 3));
                case READ_COUNT -> WindowValues.isNull(tag, values + ((long) row << shift)) ? Double.NaN : 1.0;
                default -> 1.0;
            };
        }

        private boolean qualifies(double v, double x) {
            return Numbers.isFinite(v) && (!isBivariate || Numbers.isFinite(x));
        }

        /**
         * The ROWS frame of each row: the value entering it, the current one or the one -hi rows back, is added, the
         * result written, then the value -lo rows back, which leaves the frame of the next row, subtracted. A
         * partition's ring keeps the inputs of its rows from the oldest one a next frame reads.
         */
        private void streamRows(Batch batch, long output, @Nullable WindowAccumulatorGroup group, int projectionLo) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + ringOffset;
                final long row = Unsafe.getLong(state + rowOffset);
                final double v = input(batch.values, i);
                final double x = isBivariate ? Unsafe.getDouble(batch.secondValues + ((long) i << 3)) : 0;
                if (hi == 0) {
                    if (qualifies(v, x)) {
                        // A new key assigns its first input. A reset key retains its allocated ring and adds to +0.
                        if (isPartitioned && row == 0 && !WindowRing.isAllocated(ring)) {
                            assign(state, v, x);
                        } else {
                            add(state, v, x);
                        }
                    }
                } else if (row + hi >= 0) {
                    addEntry(state, WindowRing.addressOf(ring, entrySize, row + hi));
                }
                writeResults(state, i, output, group, projectionLo);
                if (lo != Long.MIN_VALUE && row + lo >= 0) {
                    final long entry = WindowRing.addressOf(ring, entrySize, row + lo);
                    final double leaving = Unsafe.getDouble(entry);
                    final double leavingX = isBivariate ? Unsafe.getDouble(entry + Double.BYTES) : 0;
                    if (qualifies(leaving, leavingX)) {
                        subtract(state, leaving, leavingX);
                    }
                }
                final long entry = WindowRing.append(ring, batch.heap, entrySize, row);
                Unsafe.putDouble(entry, v);
                if (isBivariate) {
                    Unsafe.putDouble(entry + Double.BYTES, x);
                }
                Unsafe.putLong(state + rowOffset, row + 1);
                WindowRing.dropBefore(ring, row + 1 + (lo != Long.MIN_VALUE ? lo : hi));
            }
        }

        /**
         * The RANGE frame of each row: the partition's ring keeps its rows' timestamps and inputs that qualify, from
         * the frame's first one, or, from UNBOUNDED PRECEDING, those that did not enter the frame yet. The inputs too
         * old for the frame leave it, the current one enters the ring, then those whose distance from the current
         * timestamp is within the frame's bounds enter the frame, in timestamp order.
         */
        private void streamRange(Batch batch, long output, @Nullable WindowAccumulatorGroup group, int projectionLo) {
            final int recordSize = Long.BYTES + entrySize;
            final long minDiff = -hi;
            final long maxDiff = -lo;
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + ringOffset;
                final long row = Unsafe.getLong(state + rowOffset);
                final long timestamp = Unsafe.getLong(batch.timestamps + ((long) i << 3));
                long end = Unsafe.getLong(state + endOffset);
                long frameEnd = Unsafe.getLong(state + frameEndOffset);
                long base = WindowRing.baseOf(ring);
                if (lo != Long.MIN_VALUE) {
                    while (base < end && Numbers.saturatedAbsDiff(timestamp, Unsafe.getLong(WindowRing.addressOf(ring, recordSize, base))) > maxDiff) {
                        if (base < frameEnd) {
                            final long entry = WindowRing.addressOf(ring, recordSize, base) + Long.BYTES;
                            subtract(state, Unsafe.getDouble(entry), isBivariate ? Unsafe.getDouble(entry + Double.BYTES) : 0);
                        } else {
                            frameEnd = base + 1;
                        }
                        base++;
                        WindowRing.dropBefore(ring, base);
                    }
                }
                final double v = input(batch.values, i);
                final double x = isBivariate ? Unsafe.getDouble(batch.secondValues + ((long) i << 3)) : 0;
                if (qualifies(v, x)) {
                    final long record = WindowRing.append(ring, batch.heap, recordSize, end++);
                    Unsafe.putLong(record, timestamp);
                    Unsafe.putDouble(record + Long.BYTES, v);
                    if (isBivariate) {
                        Unsafe.putDouble(record + Long.BYTES + Double.BYTES, x);
                    }
                }
                // the first row of a partition sets the state of its partitioned frame
                boolean isFirst = isPartitioned && row == 0;
                if (lo != Long.MIN_VALUE) {
                    for (; frameEnd < end; frameEnd++) {
                        final long record = WindowRing.addressOf(ring, recordSize, frameEnd);
                        final long diff = Numbers.saturatedAbsDiff(Unsafe.getLong(record), timestamp);
                        if (diff > maxDiff || diff < minDiff) {
                            break;
                        }
                        isFirst = addRecord(state, record, isFirst);
                    }
                } else {
                    while (base < end) {
                        final long record = WindowRing.addressOf(ring, recordSize, base);
                        if (Numbers.saturatedAbsDiff(timestamp, Unsafe.getLong(record)) < minDiff) {
                            break;
                        }
                        isFirst = addRecord(state, record, isFirst);
                        base++;
                        WindowRing.dropBefore(ring, base);
                    }
                }
                writeResults(state, i, output, group, projectionLo);
                Unsafe.putLong(state + endOffset, end);
                Unsafe.putLong(state + frameEndOffset, frameEnd);
                Unsafe.putLong(state + rowOffset, row + 1);
            }
        }

        private void addEntry(long state, long entry) {
            final double v = Unsafe.getDouble(entry);
            final double x = isBivariate ? Unsafe.getDouble(entry + Double.BYTES) : 0;
            if (qualifies(v, x)) {
                add(state, v, x);
            }
        }

        /**
         * Adds the input of a RANGE ring's record, which qualifies, or sets the state from it when {@code isFirst};
         * returns false.
         */
        private boolean addRecord(long state, long record, boolean isFirst) {
            final double v = Unsafe.getDouble(record + Long.BYTES);
            final double x = isBivariate ? Unsafe.getDouble(record + Long.BYTES + Double.BYTES) : 0;
            if (isFirst) {
                assign(state, v, x);
            } else {
                add(state, v, x);
            }
            return false;
        }

        private void subtract(long state, double v, double x) {
            switch (op) {
                case AVG, SUM -> {
                    Unsafe.putDouble(state, Unsafe.getDouble(state) - v);
                    Unsafe.putLong(state + 8, Unsafe.getLong(state + 8) - 1);
                }
                case COUNT -> Unsafe.putLong(state, Unsafe.getLong(state) - 1);
                case KSUM -> {
                    final double sum = Unsafe.getDouble(state);
                    final double y = -v - Unsafe.getDouble(state + 8);
                    final double t = sum + y;
                    Unsafe.putDouble(state + 8, (t - sum) - y);
                    Unsafe.putDouble(state, t);
                    Unsafe.putLong(state + 16, Unsafe.getLong(state + 16) - 1);
                }
                case CORR, COVAR_POP, COVAR_SAMP -> {
                    Unsafe.putDouble(state, Unsafe.getDouble(state) - x);
                    Unsafe.putDouble(state + 8, Unsafe.getDouble(state + 8) - v);
                    Unsafe.putDouble(state + 16, Unsafe.getDouble(state + 16) - x * x);
                    Unsafe.putDouble(state + 24, Unsafe.getDouble(state + 24) - v * v);
                    Unsafe.putDouble(state + 32, Unsafe.getDouble(state + 32) - x * v);
                    Unsafe.putLong(state + 40, Unsafe.getLong(state + 40) - 1);
                }
                default -> {
                    Unsafe.putDouble(state, Unsafe.getDouble(state) - v);
                    Unsafe.putDouble(state + 8, Unsafe.getDouble(state + 8) - v * v);
                    Unsafe.putLong(state + 16, Unsafe.getLong(state + 16) - 1);
                }
            }
        }

        @Override
        public void write(long state, long target) {
            switch (op) {
                case AVG -> {
                    final long count = Unsafe.getLong(state + 8);
                    Unsafe.putDouble(target, count != 0 ? Unsafe.getDouble(state) / count : Double.NaN);
                }
                case COUNT -> Unsafe.putLong(target, Unsafe.getLong(state));
                case KSUM ->
                        Unsafe.putDouble(target, Unsafe.getLong(state + 16) != 0 ? Unsafe.getDouble(state) : Double.NaN);
                case SUM ->
                        Unsafe.putDouble(target, Unsafe.getLong(state + 8) != 0 ? Unsafe.getDouble(state) : Double.NaN);
                case CORR -> Unsafe.putDouble(target, isWelford
                        ? AbstractBivariateStatWindowFunctionFactory.computeCorrWelford(Unsafe.getDouble(state + 32), Unsafe.getDouble(state + 16),
                        Unsafe.getDouble(state + 24), Unsafe.getLong(state + 40))
                        : AbstractBivariateStatWindowFunctionFactory.computeCorr(Unsafe.getDouble(state + 32), Unsafe.getDouble(state + 16),
                        Unsafe.getDouble(state + 24), Unsafe.getDouble(state), Unsafe.getDouble(state + 8), Unsafe.getLong(state + 40)));
                case COVAR_POP, COVAR_SAMP -> Unsafe.putDouble(target, isWelford
                        ? AbstractBivariateStatWindowFunctionFactory.computeCovarWelford(Unsafe.getDouble(state + 32), Unsafe.getLong(state + 40), isSample)
                        : AbstractBivariateStatWindowFunctionFactory.computeCovar(Unsafe.getDouble(state + 32), Unsafe.getDouble(state),
                        Unsafe.getDouble(state + 8), Unsafe.getLong(state + 40), isSample));
                default -> Unsafe.putDouble(target, isWelford
                        ? AbstractStdDevDoubleWindowFunctionFactory.computeResultWelford(Unsafe.getDouble(state + 8), Unsafe.getLong(state + 16), isSample, isSqrt)
                        : AbstractStdDevDoubleWindowFunctionFactory.computeResult(Unsafe.getDouble(state), Unsafe.getDouble(state + 8),
                        Unsafe.getLong(state + 16), isSample, isSqrt));
            }
        }

        private void writeResults(long state, int row, long output, @Nullable WindowAccumulatorGroup group, int projectionLo) {
            final long offset = (long) row << 3;
            write(state, output + offset);
            if (group != null) {
                group.write(state, ((long) projectionLo + row) << 3);
            }
        }

        /**
         * The result of a frame of the current row alone, as legacy's class of that frame writes it: the value as it
         * is for the sums, which passes infinities on, and the count or the statistic of the one value otherwise.
         */
        private void writeCurrent(long values, long secondValues, int row, long target) {
            final double v = input(values, row);
            switch (op) {
                case AVG, KSUM, SUM -> Unsafe.putDouble(target, v);
                case COUNT -> Unsafe.putLong(target, Numbers.isFinite(v) ? 1 : 0);
                case CORR, COVAR_POP, COVAR_SAMP ->
                        Unsafe.putDouble(target, qualifies(v, Unsafe.getDouble(secondValues + ((long) row << 3)))
                                && op == COVAR_POP ? 0.0 : Double.NaN);
                default -> Unsafe.putDouble(target, Numbers.isFinite(v) && !isSample ? 0.0 : Double.NaN);
            }
        }

        private void writeEmpty(long target) {
            if (op == COUNT) {
                Unsafe.putLong(target, 0);
            } else {
                Unsafe.putDouble(target, Double.NaN);
            }
        }
    }

    /**
     * max() and min(): the greatest or least value of the frame that is not NULL, a DOUBLE that is not finite being
     * NULL, by legacy's comparator of the type: {@code Double.compare} for max(DOUBLE), {@code Numbers.compare},
     * which takes values within 1e-10 as equal, for min(DOUBLE), the order of the longs for LONG, DATE and TIMESTAMP,
     * and the order of the unscaled values for a DECIMAL of any width. Of equal values the first one in the frame
     * stays. A running frame folds the values into the extremum; a sliding frame keeps a deque of the
     * positions whose values a later value does not beat, and drops the front by its position when it leaves the
     * frame. Values keep the bytes of their type, from 1 to 32.
     */
    static final class Extremum extends Frame {
        // the streaming state: the extremum, whether there is one, the rows of the partition, the ring of the values
        // of the last rows of a ROWS frame that ends before the current row, or of the timestamps and the values of a
        // RANGE frame, the deque of positions and values, and its first position and the position after its last one,
        // and the position after the last entry of a RANGE frame's ring and the first position the frame does not hold
        static final int VALUE = 0;
        static final int HAS_VALUE = VALUE + 32;
        private static final int ROW = HAS_VALUE + Long.BYTES;
        static final int RING = ROW + Long.BYTES;
        static final int DEQUE = RING + WindowRing.SIZE;
        static final int DEQUE_END = DEQUE + WindowRing.SIZE;
        static final int END = DEQUE_END + Long.BYTES;
        static final int FRAME_END = END + Long.BYTES;
        private static final int STATE_SIZE = FRAME_END + Long.BYTES;
        // a deque entry: a position and its value, and a RANGE ring's record: a timestamp and a value
        final int entrySize;
        private final boolean isMax;
        // the deque of a sliding frame, which a frame from UNBOUNDED PRECEDING replaces with the extremum
        private final boolean isSliding;
        private final int shift;
        final int tag;
        final int width;

        Extremum(boolean isMax, int type, WindowFrame frame) {
            super(frame);
            this.isMax = isMax;
            this.tag = ColumnType.tagOf(type);
            this.shift = ColumnType.pow2SizeOf(type);
            this.width = 1 << shift;
            this.entrySize = Long.BYTES + Math.max(width, Long.BYTES);
            this.isSliding = (shape == ROWS || shape == RANGE) && lo != Long.MIN_VALUE;
        }

        @Override
        public void initialize(long state) {
            Unsafe.putLong(state + HAS_VALUE, 0);
            if (shape == ROWS || shape == RANGE) {
                Unsafe.putLong(state + ROW, 0);
                WindowRing.initialize(state + RING);
                WindowRing.initialize(state + DEQUE);
                Unsafe.putLong(state + DEQUE_END, 0);
                Unsafe.putLong(state + END, 0);
                Unsafe.putLong(state + FRAME_END, 0);
            }
        }

        @Override
        public int stateSize() {
            return switch (shape) {
                case CURRENT, EMPTY -> 0;
                case RUNNING -> ROW;
                default -> STATE_SIZE;
            };
        }

        @Override
        public int stream(Batch batch, long output) {
            switch (shape) {
                case EMPTY -> {
                    for (int i = 0; i < batch.count; i++) {
                        WindowValues.putNull(tag, output + ((long) i << shift));
                    }
                }
                case CURRENT -> Vect.memcpy(output, batch.values, (long) batch.count << shift);
                case RUNNING -> {
                    for (int i = 0; i < batch.count; i++) {
                        final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                        fold(state, HAS_VALUE, value(batch.values, i));
                        writeExtremum(Unsafe.getLong(state + HAS_VALUE) != 0 ? state + VALUE : 0, output + ((long) i << shift));
                    }
                }
                case ROWS -> streamRows(batch, output);
                case RANGE -> streamRange(batch, output);
                default -> throw new AssertionError(shape);
            }
            return batch.count;
        }

        /**
         * Folds the value at {@code value} into the extremum at {@code state}, which a long at {@code flag} tells
         * whether it has.
         */
        private void fold(long state, int flag, long value) {
            if (!isNull(value) && (Unsafe.getLong(state + flag) == 0 || isBetter(value, state))) {
                WindowValues.copy(width, value, state);
                Unsafe.putLong(state + flag, 1);
            }
        }

        /**
         * Whether the value at {@code value} beats the value at {@code other}, as legacy's comparator of the type
         * tells.
         */
        private boolean isBetter(long value, long other) {
            final int comparison = switch (tag) {
                case ColumnType.DOUBLE -> isMax ? Double.compare(Unsafe.getDouble(value), Unsafe.getDouble(other))
                        : Numbers.compare(Unsafe.getDouble(value), Unsafe.getDouble(other));
                case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                     ColumnType.DECIMAL128,
                     ColumnType.DECIMAL256 -> DecimalLimbs.compare(value, other, shift);
                // LONG, DATE and TIMESTAMP
                default -> Long.compare(Unsafe.getLong(value), Unsafe.getLong(other));
            };
            return isMax ? comparison > 0 : comparison < 0;
        }

        private boolean isNull(long value) {
            return WindowValues.isNull(tag, value);
        }

        /**
         * Pushes the entry of the value at {@code value}, of position {@code position}, onto the deque of the partition
         * at {@code state}, after dropping from its tail the entries it beats.
         */
        void push(long state, GroupByAllocator heap, long position, long value) {
            final long deque = state + DEQUE;
            final long base = WindowRing.baseOf(deque);
            long end = Unsafe.getLong(state + DEQUE_END);
            while (end > base && isBetter(value, WindowRing.addressOf(deque, entrySize, end - 1) + Long.BYTES)) {
                end--;
            }
            final long entry = WindowRing.append(deque, heap, entrySize, end);
            Unsafe.putLong(entry, position);
            WindowValues.copy(width, value, entry + Long.BYTES);
            Unsafe.putLong(state + DEQUE_END, end + 1);
        }

        /**
         * The ROWS frame of each row: the value entering it, the current one or the one -hi rows back, joins the deque,
         * or the extremum of a frame from UNBOUNDED PRECEDING, the result is written, then the front leaves the deque if
         * it is the row -lo rows back. The ring keeps the values of the last -hi rows.
         */
        private void streamRows(Batch batch, long output) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + RING;
                final long row = Unsafe.getLong(state + ROW);
                final long value = value(batch.values, i);
                final long position = row + hi;
                if (position >= 0) {
                    final long entering = hi == 0 ? value : WindowRing.addressOf(ring, width, position);
                    if (isSliding) {
                        if (!isNull(entering)) {
                            push(state, batch.heap, position, entering);
                        }
                    } else {
                        fold(state, HAS_VALUE, entering);
                    }
                }
                final long target = output + ((long) i << shift);
                if (isSliding) {
                    writeFront(state, target);
                    dropFront(state, row + lo);
                } else {
                    writeExtremum(Unsafe.getLong(state + HAS_VALUE) != 0 ? state + VALUE : 0, target);
                }
                if (hi < 0) {
                    WindowValues.copy(width, value, WindowRing.append(ring, batch.heap, width, row));
                    WindowRing.dropBefore(ring, row + 1 + hi);
                }
                Unsafe.putLong(state + ROW, row + 1);
            }
        }

        /**
         * The RANGE frame of each row: the ring keeps the timestamps and the values that are not NULL, from the frame's
         * first one, or, from UNBOUNDED PRECEDING, those that did not enter the frame yet. The values too old for the
         * frame leave it, and the deque's front with them, the current one enters the ring, then those whose distance
         * from the current timestamp is within the frame's bounds join the deque, or the extremum, in timestamp order.
         */
        private void streamRange(Batch batch, long output) {
            final long minDiff = -hi;
            final long maxDiff = -lo;
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long ring = state + RING;
                final long timestamp = Unsafe.getLong(batch.timestamps + ((long) i << 3));
                long end = Unsafe.getLong(state + END);
                long frameEnd = Unsafe.getLong(state + FRAME_END);
                long base = WindowRing.baseOf(ring);
                if (isSliding) {
                    while (base < end && Numbers.saturatedAbsDiff(timestamp, Unsafe.getLong(WindowRing.addressOf(ring, entrySize, base))) > maxDiff) {
                        if (base < frameEnd) {
                            dropFront(state, base);
                        } else {
                            frameEnd = base + 1;
                        }
                        base++;
                        WindowRing.dropBefore(ring, base);
                    }
                }
                final long value = value(batch.values, i);
                if (!isNull(value)) {
                    final long record = WindowRing.append(ring, batch.heap, entrySize, end++);
                    Unsafe.putLong(record, timestamp);
                    WindowValues.copy(width, value, record + Long.BYTES);
                }
                if (isSliding) {
                    for (; frameEnd < end; frameEnd++) {
                        final long record = WindowRing.addressOf(ring, entrySize, frameEnd);
                        final long diff = Numbers.saturatedAbsDiff(Unsafe.getLong(record), timestamp);
                        if (diff > maxDiff || diff < minDiff) {
                            break;
                        }
                        push(state, batch.heap, frameEnd, record + Long.BYTES);
                    }
                    writeFront(state, output + ((long) i << shift));
                } else {
                    while (base < end) {
                        final long record = WindowRing.addressOf(ring, entrySize, base);
                        if (Numbers.saturatedAbsDiff(timestamp, Unsafe.getLong(record)) < minDiff) {
                            break;
                        }
                        fold(state, HAS_VALUE, record + Long.BYTES);
                        base++;
                        WindowRing.dropBefore(ring, base);
                    }
                    writeExtremum(Unsafe.getLong(state + HAS_VALUE) != 0 ? state + VALUE : 0, output + ((long) i << shift));
                }
                Unsafe.putLong(state + END, end);
                Unsafe.putLong(state + FRAME_END, frameEnd);
            }
        }

        /**
         * Drops the deque's front if it is the entry of position {@code position}, which leaves the frame.
         */
        private void dropFront(long state, long position) {
            final long deque = state + DEQUE;
            final long base = WindowRing.baseOf(deque);
            if (Unsafe.getLong(state + DEQUE_END) > base && Unsafe.getLong(WindowRing.addressOf(deque, entrySize, base)) == position) {
                WindowRing.dropBefore(deque, base + 1);
            }
        }

        private long value(long values, int row) {
            return values + ((long) row << shift);
        }

        /**
         * Writes the extremum at {@code extremum}, or NULL where it is 0, at {@code target}.
         */
        private void writeExtremum(long extremum, long target) {
            if (extremum != 0) {
                WindowValues.copy(width, extremum, target);
            } else {
                WindowValues.putNull(tag, target);
            }
        }

        private void writeFront(long state, long target) {
            final long deque = state + DEQUE;
            final long base = WindowRing.baseOf(deque);
            writeExtremum(Unsafe.getLong(state + DEQUE_END) > base ? WindowRing.addressOf(deque, entrySize, base) + Long.BYTES : 0, target);
        }
    }

    /**
     * Bounded preceding ROWS max() and min() for live views. Keeps one contiguous slab per partition holding the
     * {@code bufferSize}-slot input ring immediately followed by the {@code dequeBufferSize}-slot monotonic deque,
     * matching legacy's physical slot indices, comparator, and value-equality eviction without per-row allocation
     * or integer division.
     */
    static final class LiveViewRowsExtremum extends Frame {
        static final int LO_IDX = 0;
        static final int DEQUE_START = LO_IDX + Long.BYTES;
        static final int DEQUE_END = DEQUE_START + Long.BYTES;
        static final int SLAB = DEQUE_END + Long.BYTES;
        private static final int STATE_SIZE = SLAB + Long.BYTES;
        final long bufferSize;
        final long dequeBufferSize;
        final long dequeOffset;
        final long frameSize;
        final boolean isCurrentIncluded;
        final boolean isMax;
        final long maxDequeAtRest;
        final int shift;
        final long slabBytes;
        final int tag;
        final int width;

        LiveViewRowsExtremum(boolean isMax, int type, WindowFrame frame) {
            super(frame);
            assert frame.isBoundedPrecedingRows() && frame.lo >= -Integer.MAX_VALUE;
            this.isMax = isMax;
            this.tag = ColumnType.tagOf(type);
            this.shift = ColumnType.pow2SizeOf(type);
            this.width = 1 << shift;
            this.isCurrentIncluded = hi == 0;
            this.bufferSize = -lo;
            this.frameSize = hi - lo + (hi < 0 ? 1 : 0);
            this.dequeBufferSize = hi - lo + 1;
            this.maxDequeAtRest = dequeBufferSize - 1;
            this.dequeOffset = bufferSize << shift;
            this.slabBytes = (bufferSize + dequeBufferSize) << shift;
        }

        @Override
        public void initialize(long state) {
            Unsafe.putLong(state + LO_IDX, 0);
            Unsafe.putLong(state + DEQUE_START, 0);
            Unsafe.putLong(state + DEQUE_END, 0);
            Unsafe.putLong(state + SLAB, 0);
        }

        @Override
        public int stateSize() {
            return STATE_SIZE;
        }

        @Override
        public int stream(Batch batch, long output) {
            final long bufSize = bufferSize;
            final long dqSize = dequeBufferSize;
            final long dqOff = dequeOffset;
            final long hiDelta = frameSize - 1;
            final int w = width;
            final int sh = shift;
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                long slab = Unsafe.getLong(state + SLAB);
                if (slab == 0) {
                    slab = allocateSlab(batch.heap);
                    Unsafe.putLong(state + SLAB, slab);
                }
                final long deque = slab + dqOff;
                long loIdx = Unsafe.getLong(state + LO_IDX);
                long dqStart = Unsafe.getLong(state + DEQUE_START);
                long dqEnd = Unsafe.getLong(state + DEQUE_END);
                final long current = batch.values + ((long) i << sh);
                final long hiAddr;
                if (isCurrentIncluded) {
                    hiAddr = current;
                } else {
                    long hiIdx = loIdx + hiDelta;
                    if (hiIdx >= bufSize) {
                        hiIdx -= bufSize;
                    }
                    hiAddr = slab + (hiIdx << sh);
                }
                final long target = output + ((long) i << sh);
                if (!WindowValues.isNull(tag, hiAddr)) {
                    while (dqStart != dqEnd) {
                        long backIdx = dqEnd - 1;
                        if (backIdx >= dqSize) {
                            backIdx -= dqSize;
                        }
                        if (isBetter(hiAddr, deque + (backIdx << sh))) {
                            dqEnd--;
                        } else {
                            break;
                        }
                    }
                    if (dqEnd - dqStart >= dqSize) {
                        throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                                .put("live view extremum ROWS deque invariant violated");
                    }
                    long insertIdx = dqEnd;
                    if (insertIdx >= dqSize) {
                        insertIdx -= dqSize;
                    }
                    WindowValues.copy(w, hiAddr, deque + (insertIdx << sh));
                    dqEnd++;
                    WindowValues.copy(w, deque + (dqStart << sh), target);
                } else if (dqStart != dqEnd) {
                    WindowValues.copy(w, deque + (dqStart << sh), target);
                } else {
                    WindowValues.putNull(tag, target);
                }
                final long loAddr = slab + (loIdx << sh);
                if (dqStart != dqEnd && !WindowValues.isNull(tag, loAddr) && isEqual(loAddr, deque + (dqStart << sh))) {
                    if (++dqStart == dqSize) {
                        dqStart = 0;
                        dqEnd -= dqSize;
                    }
                }
                WindowValues.copy(w, current, loAddr);
                if (++loIdx == bufSize) {
                    loIdx = 0;
                }
                Unsafe.putLong(state + LO_IDX, loIdx);
                Unsafe.putLong(state + DEQUE_START, dqStart);
                Unsafe.putLong(state + DEQUE_END, dqEnd);
            }
            return batch.count;
        }

        long allocateSlab(GroupByAllocator heap) {
            final long slab = heap.malloc(slabBytes);
            fillRingNull(slab);
            Vect.memset(slab + dequeOffset, dequeBufferSize << shift, 0);
            return slab;
        }

        void fillRingNull(long slab) {
            final int sh = shift;
            for (long i = 0; i < bufferSize; i++) {
                WindowValues.putNull(tag, slab + (i << sh));
            }
        }

        boolean isBetter(long candidate, long existing) {
            final int comparison = switch (tag) {
                case ColumnType.DOUBLE ->
                        isMax ? Double.compare(Unsafe.getDouble(candidate), Unsafe.getDouble(existing))
                                : Numbers.compare(Unsafe.getDouble(candidate), Unsafe.getDouble(existing));
                case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                     ColumnType.DECIMAL128,
                     ColumnType.DECIMAL256 -> DecimalLimbs.compare(candidate, existing, shift);
                default -> Long.compare(Unsafe.getLong(candidate), Unsafe.getLong(existing));
            };
            return isMax ? comparison > 0 : comparison < 0;
        }

        boolean isEqual(long left, long right) {
            return switch (tag) {
                // Legacy equates -0.0 and +0.0 on eviction via primitive ==.
                case ColumnType.DOUBLE -> Unsafe.getDouble(left) == Unsafe.getDouble(right);
                case ColumnType.DECIMAL8 -> Unsafe.getByte(left) == Unsafe.getByte(right);
                case ColumnType.DECIMAL16 -> Unsafe.getShort(left) == Unsafe.getShort(right);
                case ColumnType.DECIMAL32 -> Unsafe.getInt(left) == Unsafe.getInt(right);
                case ColumnType.DECIMAL128 -> Unsafe.getLong(left) == Unsafe.getLong(right)
                        && Unsafe.getLong(left + 8) == Unsafe.getLong(right + 8);
                case ColumnType.DECIMAL256 -> Unsafe.getLong(left) == Unsafe.getLong(right)
                        && Unsafe.getLong(left + 8) == Unsafe.getLong(right + 8)
                        && Unsafe.getLong(left + 16) == Unsafe.getLong(right + 16)
                        && Unsafe.getLong(left + 24) == Unsafe.getLong(right + 24);
                default -> Unsafe.getLong(left) == Unsafe.getLong(right);
            };
        }
    }
}
