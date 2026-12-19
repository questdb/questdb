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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.engine.functions.window.AbstractBivariateStatWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.AbstractStdDevDoubleWindowFunctionFactory;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.window.WindowContext;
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
 *     <li>a frame of the whole partition: one reduction per partition, see {@link WindowKernel#reduce};</li>
 *     <li>a running frame, from UNBOUNDED PRECEDING to the current row, ROWS or RANGE: a running state;</li>
 *     <li>a sliding ROWS frame: the value entering the frame is added, the result written, then the value leaving it
 *     subtracted; a sliding RANGE frame: the values too old leave first, then those that enter are added;</li>
 *     <li>a ROWS frame that ends a bounded count of rows after the current one: the frame of the row that many rows
 *     later that ends at it, as {@code FollowingRowsFrame} evaluates it.</li>
 * </ul>
 * A value that is NULL, or a DOUBLE that is not finite, contributes nothing. The first value a partitioned whole
 * frame reads, and the current row's value that the first row of a partition adds to a sliding frame, set the state
 * where legacy's partitioned classes set it, which keeps the sign of a -0.0 that 0.0 plus it loses. The moments and
 * the covariances keep Welford's state in running and whole frames and sums of powers in sliding ones, as legacy.
 * A materialized window streams its sorted rows through the kernel of every shape legacy streams, see
 * {@link WindowKernel#streamsSorted}.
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
    static final int FOLLOWING = 2;
    static final int RANGE = 3;
    static final int ROWS = 4;
    static final int RUNNING = 5;
    static final int WHOLE = 6;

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
            if (frame.isBoundedPrecedingRows()) {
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
     * Whether a frame aggregate streams {@code frame}: a frame that reads no row after the current one, as legacy
     * streams it, but a frame of the whole partition.
     */
    static boolean isStreamable(WindowFrame frame) {
        return frame.isEmpty() || !frame.isWhole() && frame.hi <= 0;
    }

    private static int shapeOf(WindowFrame frame) {
        if (frame.isEmpty()) {
            return EMPTY;
        }
        if (frame.isWhole()) {
            return WHOLE;
        }
        if (frame.isCountingTime()) {
            return RANGE;
        }
        if (frame.lo == Long.MIN_VALUE && frame.hi == 0) {
            return RUNNING;
        }
        if (frame.lo == 0 && frame.hi == 0) {
            return CURRENT;
        }
        return frame.hi > 0 ? FOLLOWING : ROWS;
    }

    /**
     * A kernel over a frame of one of the shapes of the class comment, with its bounds; the frame aggregates of
     * DECIMAL values extend it too, see {@link WindowDecimalKernels}.
     */
    abstract static class Frame implements WindowKernel {
        final long hi;
        final boolean isExcluding;
        final long lo;
        // a FOLLOWING frame: the start of the frame of the row f rows later that ends at it, and the rows the frame
        // reads before the current one, Long.MAX_VALUE for UNBOUNDED PRECEDING
        final long innerLo;
        final long preceding;
        final int shape;

        Frame(WindowFrame frame) {
            this.shape = shapeOf(frame);
            this.lo = frame.lo;
            this.hi = frame.hi;
            this.isExcluding = frame.isExcludingCurrent;
            if (shape == FOLLOWING) {
                preceding = lo == Long.MIN_VALUE ? Long.MAX_VALUE : -lo;
                // a frame of more rows than the largest frame, so than a partition holds, starts at the partition's
                // first row
                innerLo = preceding > WindowContext.MAX_ROWS_FRAME_BOUND - hi ? Long.MIN_VALUE : -(preceding + hi);
            } else {
                preceding = 0;
                innerLo = 0;
            }
        }

        @Override
        public boolean isBackward() {
            return false;
        }

        @Override
        public boolean readsPeers() {
            return false;
        }

        @Override
        public boolean readsTimestamps() {
            return shape == RANGE;
        }

        @Override
        public boolean streamsSorted() {
            return shape != WHOLE && shape != FOLLOWING;
        }

        static int ordinal(Run run, int position) {
            return Unsafe.getInt(run.ordinals + ((long) position << 2));
        }
    }

    /** A fixed ROWS frame contains a known number of rows at each position in the partition. */
    private static final class CountStarRows extends Frame {
        private final long width;

        CountStarRows(WindowFrame frame) {
            super(frame);
            this.width = hi - lo + 1;
        }

        @Override
        public void evaluate(Run run) {
            for (int p = run.lo; p < run.hi; p++) {
                Unsafe.putLong(run.results + ((long) ordinal(run, p) << 3), count(p - run.lo + 1L));
            }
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
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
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
            this.isWelford = shape == RUNNING || shape == WHOLE || shape == FOLLOWING && innerLo == Long.MIN_VALUE;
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
        public void evaluate(Run run) {
            assert shape == FOLLOWING;
            final long state = run.state;
            final int lo = run.lo;
            final int count = run.hi - lo;
            final long following = hi;
            initialize(state);
            for (int i = 0; i < count; i++) {
                final int ordinal = ordinal(run, lo + i);
                readFollowingInput(run, ordinal);
                if (i >= following) {
                    write(state, run.results + ((long) ordinal(run, (int) (lo + i - following)) << 3));
                }
                if (innerLo != Long.MIN_VALUE && i + innerLo >= 0) {
                    subtractInput(state, run.values, run.secondValues, ordinal(run, (int) (lo + i + innerLo)));
                }
            }
            // from position max(0, count - f) on, frames end at the partition's last row: one that starts at its first
            // row is the frame the last row evaluated, and any other one is evaluated anew from its first row
            final long whole = run.state + accumulatorSize;
            Vect.memcpy(whole, state, accumulatorSize);
            for (long position = Math.max(0, count - following); position < count; position++) {
                final long target = run.results + ((long) ordinal(run, (int) (lo + position)) << 3);
                if (position > preceding) {
                    initialize(state);
                    for (long k = position - preceding; k < count; k++) {
                        readFollowingInput(run, ordinal(run, (int) (lo + k)));
                    }
                    write(state, target);
                } else {
                    write(whole, target);
                }
            }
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

        /**
         * Reduces each partition, in the window's order, to the state of its values, then writes each row's result;
         * a frame that excludes the current row keeps, for each position, the state of the values before it in its
         * partition, and writes the state of those merged with the state of the values after it.
         */
        @Override
        public void reduce(Reduction reduction) {
            final int size = accumulatorSize;
            final long reductions = reduction.reductions;
            for (int p = 0; p < reduction.partitionCount; p++) {
                Vect.memset(reductions + (long) p * size, size, 0);
            }
            final int count = reduction.count;
            if (isExcluding) {
                for (int i = 0; i < count; i++) {
                    final int row = reduction.sequenceAt(i);
                    final long state = reduction.reductionOf(row, size);
                    Vect.memcpy(reduction.scratch + (long) i * size, state, size);
                    addInput(state, reduction.values, reduction.secondValues, row);
                }
                for (int p = 0; p < reduction.partitionCount; p++) {
                    Vect.memset(reductions + (long) p * size, size, 0);
                }
                for (int i = count - 1; i >= 0; i--) {
                    final int row = reduction.sequenceAt(i);
                    final long state = reduction.reductionOf(row, size);
                    final long before = reduction.scratch + (long) i * size;
                    merge(before, state);
                    write(before, reduction.results + ((long) row << 3));
                    addInput(state, reduction.values, reduction.secondValues, row);
                }
                return;
            }
            for (int i = 0; i < count; i++) {
                final int row = reduction.sequenceAt(i);
                final long state = reduction.reductionOf(row, size);
                final double v = input(reduction.values, row);
                final double x = isBivariate ? Unsafe.getDouble(reduction.secondValues + ((long) row << 3)) : 0;
                if (qualifies(v, x)) {
                    // a partitioned whole frame sets its state from its first value
                    if (isPartitioned && count(state) == 0) {
                        assign(state, v, x);
                    } else {
                        add(state, v, x);
                    }
                }
            }
            for (int i = 0; i < count; i++) {
                final int row = reduction.rowAt(i);
                write(reduction.reductionOf(row, size), reduction.results + ((long) row << 3));
            }
        }

        @Override
        public int reductionSize() {
            return shape == WHOLE ? accumulatorSize : 0;
        }

        @Override
        public int scratchSize() {
            // the state of the values before each row of a frame that excludes the row
            return shape == WHOLE && isExcluding ? accumulatorSize : 0;
        }

        @Override
        public int stateSize() {
            return switch (shape) {
                case CURRENT, EMPTY, WHOLE -> 0;
                // the state of the frame that ends at the current row, and of the last row's frame
                case FOLLOWING -> 2 * accumulatorSize;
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

        boolean isRunningDoubleCount() {
            return shape == RUNNING && read == READ_COUNT && tag == ColumnType.DOUBLE;
        }

        // The count in a running DOUBLE sum, Kahan sum or Welford state includes exactly the finite inputs.
        // The bivariate kernels require both values to be finite.
        int runningFiniteCountOffset() {
            if (shape != RUNNING) {
                return -1;
            }
            return switch (op) {
                case AVG, SUM, KSUM, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP -> accumulatorSize - Long.BYTES;
                default -> -1;
            };
        }

        // The four scalar moment results use mean/M2/count. The bivariate results share both means and all
        // three centered sums. Kahan compensation has its own meaning even where its record has the same width.
        @Override
        @Nullable
        public WindowAccumulatorGroup.Family sharedFamily() {
            return switch (op) {
                case AVG, SUM -> shape == RUNNING || shape == ROWS || shape == RANGE ? WindowAccumulatorGroup.Family.SUM_COUNT : null;
                case VAR_POP, VAR_SAMP, STDDEV_POP, STDDEV_SAMP -> shape == RUNNING ? WindowAccumulatorGroup.Family.WELFORD : null;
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
                default -> throw new AssertionError("a frame that reads rows after the current one does not stream");
            }
            return batch.count;
        }

        private void streamRunning(Batch batch, long output, @Nullable WindowAccumulatorGroup group, int projectionLo) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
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

        private long count(long state) {
            return Unsafe.getLong(state + accumulatorSize - Long.BYTES);
        }

        private void readFollowingInput(Run run, int ordinal) {
            if (run.readFollowingInput != null) {
                run.readFollowingInput.accept(ordinal);
            }
            addInput(run.state, run.values, run.secondValues, ordinal);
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

        /**
         * Merges the state at {@code source} of other values into the state at {@code target}: Chan's pairwise
         * formulas for Welford's states.
         */
        private void merge(long target, long source) {
            switch (op) {
                case AVG, SUM -> {
                    Unsafe.putDouble(target, Unsafe.getDouble(target) + Unsafe.getDouble(source));
                    Unsafe.putLong(target + 8, Unsafe.getLong(target + 8) + Unsafe.getLong(source + 8));
                }
                case COUNT -> Unsafe.putLong(target, Unsafe.getLong(target) + Unsafe.getLong(source));
                case KSUM -> {
                    // the source's sum less its lost low part, Kahan-added to the target
                    final double sum = Unsafe.getDouble(target);
                    final double y = (Unsafe.getDouble(source) - Unsafe.getDouble(source + 8)) - Unsafe.getDouble(target + 8);
                    final double t = sum + y;
                    Unsafe.putDouble(target + 8, (t - sum) - y);
                    Unsafe.putDouble(target, t);
                    Unsafe.putLong(target + 16, Unsafe.getLong(target + 16) + Unsafe.getLong(source + 16));
                }
                case CORR, COVAR_POP, COVAR_SAMP -> {
                    final long nb = Unsafe.getLong(source + 40);
                    if (nb == 0) {
                        return;
                    }
                    final long na = Unsafe.getLong(target + 40);
                    if (na == 0) {
                        Vect.memcpy(target, source, 48);
                        return;
                    }
                    final double n = na + nb;
                    final double dx = Unsafe.getDouble(source) - Unsafe.getDouble(target);
                    final double dy = Unsafe.getDouble(source + 8) - Unsafe.getDouble(target + 8);
                    final double product = (double) na * nb;
                    Unsafe.putDouble(target, Unsafe.getDouble(target) + dx * nb / n);
                    Unsafe.putDouble(target + 8, Unsafe.getDouble(target + 8) + dy * nb / n);
                    Unsafe.putDouble(target + 16, Unsafe.getDouble(target + 16) + Unsafe.getDouble(source + 16) + dx * dx * product / n);
                    Unsafe.putDouble(target + 24, Unsafe.getDouble(target + 24) + Unsafe.getDouble(source + 24) + dy * dy * product / n);
                    Unsafe.putDouble(target + 32, Unsafe.getDouble(target + 32) + Unsafe.getDouble(source + 32) + dx * dy * product / n);
                    Unsafe.putLong(target + 40, na + nb);
                }
                default -> {
                    final long nb = Unsafe.getLong(source + 16);
                    if (nb == 0) {
                        return;
                    }
                    final long na = Unsafe.getLong(target + 16);
                    if (na == 0) {
                        Vect.memcpy(target, source, 24);
                        return;
                    }
                    final double n = na + nb;
                    final double delta = Unsafe.getDouble(source) - Unsafe.getDouble(target);
                    Unsafe.putDouble(target, Unsafe.getDouble(target) + delta * nb / n);
                    Unsafe.putDouble(target + 8, Unsafe.getDouble(target + 8) + Unsafe.getDouble(source + 8) + delta * delta * ((double) na * nb) / n);
                    Unsafe.putLong(target + 16, na + nb);
                }
            }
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
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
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
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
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

        private void subtractInput(long state, long values, long secondValues, int row) {
            final double v = input(values, row);
            final double x = isBivariate ? Unsafe.getDouble(secondValues + ((long) row << 3)) : 0;
            if (qualifies(v, x)) {
                subtract(state, v, x);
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
                case KSUM -> Unsafe.putDouble(target, Unsafe.getLong(state + 16) != 0 ? Unsafe.getDouble(state) : Double.NaN);
                case SUM -> Unsafe.putDouble(target, Unsafe.getLong(state + 8) != 0 ? Unsafe.getDouble(state) : Double.NaN);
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
                case CORR, COVAR_POP, COVAR_SAMP -> Unsafe.putDouble(target, qualifies(v, Unsafe.getDouble(secondValues + ((long) row << 3)))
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
     * stays. A running frame and a whole one fold the values into the extremum; a sliding frame keeps a deque of the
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
        // a reduction: the extremum, then whether there is one
        private final int reductionSize;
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
            this.reductionSize = entrySize;
            this.isSliding = shape == ROWS && lo != Long.MIN_VALUE || shape == RANGE && lo != Long.MIN_VALUE
                    || shape == FOLLOWING && innerLo != Long.MIN_VALUE;
        }

        @Override
        public void evaluate(Run run) {
            assert shape == FOLLOWING;
            final int lo = run.lo;
            final int count = run.hi - lo;
            final long following = hi;
            // the deque, positions of the run in the scratch, from head to tail
            final long deque = run.scratch;
            int head = 0;
            int tail = 0;
            // the extremum, the value of a row of the run, or 0
            long extremum = 0;
            for (int i = 0; i < count; i++) {
                final long value = readFollowingValue(run, ordinal(run, lo + i));
                if (isSliding) {
                    if (!isNull(value)) {
                        while (tail > head && isBetter(value, value(run.values, ordinal(run, lo + Unsafe.getInt(deque + ((long) (tail - 1) << 2)))))) {
                            tail--;
                        }
                        Unsafe.putInt(deque + ((long) tail++ << 2), i);
                    }
                    if (i >= following) {
                        writeExtremum(tail > head ? value(run.values, ordinal(run, lo + Unsafe.getInt(deque + ((long) head << 2)))) : 0,
                                result(run, (int) (lo + i - following)));
                    }
                    if (tail > head && Unsafe.getInt(deque + ((long) head << 2)) == i + innerLo) {
                        head++;
                    }
                } else {
                    if (!isNull(value) && (extremum == 0 || isBetter(value, extremum))) {
                        extremum = value;
                    }
                    if (i >= following) {
                        writeExtremum(extremum, result(run, (int) (lo + i - following)));
                    }
                }
            }
            // the frame that the last row evaluated
            final long whole = isSliding ? (tail > head ? value(run.values, ordinal(run, lo + Unsafe.getInt(deque + ((long) head << 2)))) : 0) : extremum;
            for (long position = Math.max(0, count - following); position < count; position++) {
                final long target = result(run, (int) (lo + position));
                if (position > preceding) {
                    // a deque from the frame's first row, which holds the frame
                    head = 0;
                    tail = 0;
                    for (long k = position - preceding; k < count; k++) {
                        final long value = readFollowingValue(run, ordinal(run, (int) (lo + k)));
                        if (!isNull(value)) {
                            while (tail > head && isBetter(value, value(run.values, ordinal(run, lo + Unsafe.getInt(deque + ((long) (tail - 1) << 2)))))) {
                                tail--;
                            }
                            Unsafe.putInt(deque + ((long) tail++ << 2), (int) k);
                        }
                    }
                    writeExtremum(tail > head ? value(run.values, ordinal(run, lo + Unsafe.getInt(deque + ((long) head << 2)))) : 0, target);
                } else {
                    writeExtremum(whole, target);
                }
            }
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

        /**
         * Folds each partition's values, in the window's order, into its extremum, then writes each row's result; a
         * frame that excludes the current row folds each row's values before it in its partition, and writes the better
         * of that extremum and the extremum of the values after it.
         */
        @Override
        public void reduce(Reduction reduction) {
            final long reductions = reduction.reductions;
            final int size = reductionSize;
            final int flag = size - Long.BYTES;
            for (int p = 0; p < reduction.partitionCount; p++) {
                Unsafe.putLong(reductions + (long) p * size + flag, 0);
            }
            final int count = reduction.count;
            if (isExcluding) {
                for (int i = 0; i < count; i++) {
                    final int row = reduction.sequenceAt(i);
                    final long state = reduction.reductionOf(row, size);
                    Vect.memcpy(reduction.scratch + (long) i * size, state, size);
                    fold(state, flag, value(reduction.values, row));
                }
                for (int p = 0; p < reduction.partitionCount; p++) {
                    Unsafe.putLong(reductions + (long) p * size + flag, 0);
                }
                for (int i = count - 1; i >= 0; i--) {
                    final int row = reduction.sequenceAt(i);
                    final long state = reduction.reductionOf(row, size);
                    final long before = reduction.scratch + (long) i * size;
                    if (Unsafe.getLong(state + flag) != 0) {
                        fold(before, flag, state);
                    }
                    writeExtremum(Unsafe.getLong(before + flag) != 0 ? before : 0, reduction.results + ((long) row << shift));
                    fold(state, flag, value(reduction.values, row));
                }
                return;
            }
            for (int i = 0; i < count; i++) {
                final int row = reduction.sequenceAt(i);
                fold(reduction.reductionOf(row, size), flag, value(reduction.values, row));
            }
            for (int i = 0; i < count; i++) {
                final int row = reduction.rowAt(i);
                final long state = reduction.reductionOf(row, size);
                writeExtremum(Unsafe.getLong(state + flag) != 0 ? state : 0, reduction.results + ((long) row << shift));
            }
        }

        @Override
        public int reductionSize() {
            return shape == WHOLE ? reductionSize : 0;
        }

        @Override
        public int scratchSize() {
            return switch (shape) {
                // the extremum of the values before each row of a frame that excludes the row
                case WHOLE -> isExcluding ? reductionSize : 0;
                // the deque's positions
                case FOLLOWING -> Integer.BYTES;
                default -> 0;
            };
        }

        @Override
        public int stateSize() {
            return switch (shape) {
                case CURRENT, EMPTY, FOLLOWING, WHOLE -> 0;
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
                        final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                        fold(state, HAS_VALUE, value(batch.values, i));
                        writeExtremum(Unsafe.getLong(state + HAS_VALUE) != 0 ? state + VALUE : 0, output + ((long) i << shift));
                    }
                }
                case ROWS -> streamRows(batch, output);
                case RANGE -> streamRange(batch, output);
                default -> throw new AssertionError("a frame that reads rows after the current one does not stream");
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
                case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128,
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

        private long result(Run run, int position) {
            return run.results + ((long) ordinal(run, position) << shift);
        }

        /**
         * The ROWS frame of each row: the value entering it, the current one or the one -hi rows back, joins the deque,
         * or the extremum of a frame from UNBOUNDED PRECEDING, the result is written, then the front leaves the deque if
         * it is the row -lo rows back. The ring keeps the values of the last -hi rows.
         */
        private void streamRows(Batch batch, long output) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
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
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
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

        /**
         * The address of the value of row {@code row} of {@code values}.
         */
        private long readFollowingValue(Run run, int row) {
            if (run.readFollowingInput != null) {
                run.readFollowingInput.accept(row);
            }
            return value(run.values, row);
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
}
