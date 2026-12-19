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
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.griffin.SqlUtil;
import io.questdb.std.DoubleList;
import io.questdb.std.DoubleSort;
import io.questdb.std.LongSort;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The window functions of their own algorithm:
 * <ul>
 *     <li>the exponential moving averages, avg(x, kind, param) and its volume-weighted form avg(x, kind, param,
 *     volume), over the rows of the partition up to the current one, with a fixed alpha or one that decays over the
 *     designated timestamps' distance from the previous row's;</li>
 *     <li>percentile_cont(), percentile_disc() and their quantile_ aliases, of one percentile or of a list of them,
 *     over the values of the whole partition.</li>
 * </ul>
 */
final class WindowSpecialKernels {
    private WindowSpecialKernels() {
    }

    /**
     * The exponential moving average of the partition's rows up to the current one, as legacy's function computes it:
     * a row whose value is not finite, or of a volume-weighted average whose price or volume is not finite or whose
     * volume is not positive, leaves the average, which is NULL before the first row that sets it; with a decaying
     * alpha, every row moves the previous timestamp on, as legacy moves it (design Appendix A, W6).
     */
    static final class Ema implements WindowKernel {
        // the average, or the numerator and the denominator of a volume-weighted one, whether a row set them, and the
        // previous row's timestamp
        private static final int VALUE = 0;
        private static final int DENOMINATOR = VALUE + Double.BYTES;
        private static final int HAS_VALUE = DENOMINATOR + Double.BYTES;
        private static final int TIMESTAMP = HAS_VALUE + Long.BYTES;
        private static final int STATE_SIZE = TIMESTAMP + Long.BYTES;
        private final double alpha;
        private final boolean isVolumeWeighted;
        // the time constant of a decaying alpha in the designated timestamp's units, 0 for a fixed alpha
        private final long tau;

        Ema(boolean isVolumeWeighted, double alpha, long tau) {
            this.isVolumeWeighted = isVolumeWeighted;
            this.alpha = alpha;
            this.tau = tau;
        }

        @Override
        public void evaluate(Run run) {
            throw new AssertionError("a moving average streams its sorted rows");
        }

        @Override
        public void initialize(long state) {
            Unsafe.putDouble(state + VALUE, Double.NaN);
            Unsafe.putDouble(state + DENOMINATOR, Double.NaN);
            Unsafe.putLong(state + HAS_VALUE, 0);
            Unsafe.putLong(state + TIMESTAMP, 0);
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
            return tau != 0;
        }

        @Override
        public int stateSize() {
            return STATE_SIZE;
        }

        @Override
        public int stream(Batch batch, long output) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                final double value = Unsafe.getDouble(batch.values + ((long) i << 3));
                final double volume = isVolumeWeighted ? Unsafe.getDouble(batch.secondValues + ((long) i << 3)) : 0;
                final long timestamp = tau != 0 ? Unsafe.getLong(batch.timestamps + ((long) i << 3)) : 0;
                final boolean isSet = Unsafe.getLong(state + HAS_VALUE) != 0;
                if (isVolumeWeighted ? Numbers.isFinite(value) && Numbers.isFinite(volume) && volume > 0 : Numbers.isFinite(value)) {
                    final double previous = Unsafe.getDouble(state + VALUE);
                    // a volume-weighted state stays finite once set; an average that overflowed starts again
                    if (isSet && (isVolumeWeighted || Numbers.isFinite(previous))) {
                        final double alpha = alphaOf(state, timestamp);
                        if (isVolumeWeighted) {
                            Unsafe.putDouble(state + VALUE, alpha * value * volume + (1 - alpha) * previous);
                            Unsafe.putDouble(state + DENOMINATOR, alpha * volume + (1 - alpha) * Unsafe.getDouble(state + DENOMINATOR));
                        } else {
                            Unsafe.putDouble(state + VALUE, alpha * value + (1 - alpha) * previous);
                        }
                    } else {
                        Unsafe.putDouble(state + VALUE, isVolumeWeighted ? value * volume : value);
                        Unsafe.putDouble(state + DENOMINATOR, volume);
                        Unsafe.putLong(state + HAS_VALUE, 1);
                    }
                }
                Unsafe.putLong(state + TIMESTAMP, timestamp);
                final long target = output + ((long) i << 3);
                if (!isVolumeWeighted) {
                    // NULL until a row sets the average, whatever an anchor reset of a live view left in it
                    Unsafe.putDouble(target, Unsafe.getLong(state + HAS_VALUE) != 0 ? Unsafe.getDouble(state + VALUE) : Double.NaN);
                } else {
                    Unsafe.putDouble(target, Unsafe.getLong(state + HAS_VALUE) != 0
                            ? Unsafe.getDouble(state + VALUE) / Unsafe.getDouble(state + DENOMINATOR) : Double.NaN);
                }
            }
            return batch.count;
        }

        @Override
        public boolean streamsSorted() {
            return true;
        }

        /**
         * The fixed alpha, or the alpha of the distance from the previous row's timestamp: 1 for a distance that is
         * not positive, {@code 1 - exp(-distance / tau)} otherwise.
         */
        private double alphaOf(long state, long timestamp) {
            if (tau == 0) {
                return alpha;
            }
            final long dt = timestamp - Unsafe.getLong(state + TIMESTAMP);
            return dt <= 0 ? 1.0 : 1.0 - Math.exp(-(double) dt / tau);
        }
    }

    /**
     * percentile_cont() and percentile_disc() of a list of percentiles, of the partition's DOUBLE values that are
     * finite, into a DOUBLE[] of a value per percentile, as legacy computes them: the values in the partition's order,
     * sorted, and each percentile of the list validated and read off them by interpolation or by its index of the
     * discrete percentile. A partition of no values is NULL; a partition of values validates the list, whose errors
     * name its position.
     */
    static final class MultiPercentile implements WindowKernel {
        private static final int TYPE = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        private final BorrowedArray array = new BorrowedArray();
        private final boolean isContinuous;
        // the percentiles of the list, null for a NULL list
        private final @Nullable DoubleList percentiles;
        private final int percentilesPosition;

        MultiPercentile(boolean isContinuous, @Nullable DoubleList percentiles, int percentilesPosition) {
            this.isContinuous = isContinuous;
            this.percentiles = percentiles;
            this.percentilesPosition = percentilesPosition;
        }

        @Override
        public void evaluate(Run run) {
            // the run's finite values, in its order, in the run's own part of the scratch
            final long values = run.scratch + ((long) run.lo << 3);
            long size = 0;
            for (int p = run.lo; p < run.hi; p++) {
                final double value = Unsafe.getDouble(run.values + ((long) Unsafe.getInt(run.ordinals + ((long) p << 2)) << 3));
                if (Numbers.isFinite(value)) {
                    Unsafe.putDouble(values + (size++ << 3), value);
                }
            }
            if (size == 0) {
                // the result columns start NULL
                return;
            }
            if (percentiles == null) {
                array.ofNull();
                SqlUtil.getPercentileCount(array, percentilesPosition);
            }
            assert percentiles != null;
            DoubleSort.sort(values, 0, size - 1);
            // the result array in the run's state: its shape, then a value per percentile
            final int count = percentiles.size();
            final long result = run.state + Long.BYTES;
            Unsafe.putInt(run.state, count);
            for (int i = 0; i < count; i++) {
                final double percentile = SqlUtil.validatePercentile(percentiles.getQuick(i), percentilesPosition);
                final double value;
                if (isContinuous) {
                    final double position = percentile * (size - 1);
                    final long lowerIndex = (long) Math.floor(position);
                    final long upperIndex = (long) Math.ceil(position);
                    final double lowerValue = Unsafe.getDouble(values + (lowerIndex << 3));
                    value = lowerIndex == upperIndex ? lowerValue
                            : SqlUtil.interpolatePercentile(lowerValue, Unsafe.getDouble(values + (upperIndex << 3)), position - lowerIndex);
                } else {
                    value = Unsafe.getDouble(values + (SqlUtil.getPercentileDiscIndex(percentile, size) << 3));
                }
                Unsafe.putDouble(result + ((long) i << 3), value);
            }
            array.of(TYPE, run.state, result, count << 3);
            for (int p = run.lo; p < run.hi; p++) {
                run.putArray(Unsafe.getInt(run.ordinals + ((long) p << 2)), array);
            }
        }

        @Override
        public void initialize(long state) {
            throw new AssertionError("a percentile of a partition keeps no streaming state");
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
        public int scratchSize() {
            // the values of each run
            return Long.BYTES;
        }

        @Override
        public int stateSize() {
            // the shape and the values of the result array
            return Long.BYTES + (percentiles != null ? percentiles.size() << 3 : 0);
        }

        @Override
        public int stream(Batch batch, long output) {
            throw new AssertionError("a percentile of a partition does not stream");
        }
    }

    /**
     * percentile_cont() and percentile_disc() of the partition's values that are not NULL, a DOUBLE that is not finite
     * being NULL, as legacy selects them: the values in the partition's order, the quick select of legacy's sort of the
     * type on them, and its interpolation or its index of the discrete percentile. A partition of values validates the
     * percentile, whose error names the percentile's position. A frame of no rows is NULL.
     */
    static final class Percentile implements WindowKernel {
        private final boolean isContinuous;
        private final boolean isDouble;
        private final boolean isEmpty;
        private final double percentile;
        private final int percentilePosition;

        Percentile(boolean isContinuous, int type, double percentile, int percentilePosition, boolean isEmpty) {
            this.isContinuous = isContinuous;
            this.isDouble = ColumnType.tagOf(type) == ColumnType.DOUBLE;
            this.percentile = percentile;
            this.percentilePosition = percentilePosition;
            this.isEmpty = isEmpty;
        }

        @Override
        public void evaluate(Run run) {
            assert !isEmpty;
            // the run's values that are not NULL, in its order, in the run's own part of the scratch
            final long values = run.scratch + ((long) run.lo << 3);
            long size = 0;
            for (int p = run.lo; p < run.hi; p++) {
                final long value = Unsafe.getLong(run.values + ((long) Unsafe.getInt(run.ordinals + ((long) p << 2)) << 3));
                if (isDouble ? Numbers.isFinite(Double.longBitsToDouble(value)) : value != Numbers.LONG_NULL) {
                    Unsafe.putLong(values + (size++ << 3), value);
                }
            }
            final long result;
            if (size == 0) {
                result = isDouble ? Double.doubleToRawLongBits(Double.NaN) : Numbers.LONG_NULL;
            } else {
                final double percentile = SqlUtil.validatePercentile(this.percentile, percentilePosition);
                if (isContinuous) {
                    final double position = percentile * (size - 1);
                    final long lowerIndex = (long) Math.floor(position);
                    final long upperIndex = (long) Math.ceil(position);
                    // everything right of lowerIndex is at least its value after the first selection, so the second one
                    // finds the next order statistic
                    DoubleSort.quickSelect(values, 0, size - 1, lowerIndex);
                    if (upperIndex != lowerIndex) {
                        DoubleSort.quickSelect(values, lowerIndex + 1, size - 1, upperIndex);
                    }
                    final double lowerValue = Unsafe.getDouble(values + (lowerIndex << 3));
                    result = Double.doubleToRawLongBits(lowerIndex == upperIndex ? lowerValue
                            : SqlUtil.interpolatePercentile(lowerValue, Unsafe.getDouble(values + (upperIndex << 3)), position - lowerIndex));
                } else {
                    final long index = SqlUtil.getPercentileDiscIndex(percentile, size);
                    if (isDouble) {
                        DoubleSort.quickSelect(values, 0, size - 1, index);
                    } else {
                        LongSort.quickSelect(values, 0, size - 1, index);
                    }
                    result = Unsafe.getLong(values + (index << 3));
                }
            }
            for (int p = run.lo; p < run.hi; p++) {
                Unsafe.putLong(run.results + ((long) Unsafe.getInt(run.ordinals + ((long) p << 2)) << 3), result);
            }
        }

        @Override
        public void initialize(long state) {
            throw new AssertionError("a percentile of a partition keeps no streaming state");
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
        public int scratchSize() {
            // the values of each run
            return isEmpty ? 0 : Long.BYTES;
        }

        @Override
        public int stateSize() {
            return 0;
        }

        @Override
        public boolean streamsSorted() {
            return isEmpty;
        }

        @Override
        public int stream(Batch batch, long output) {
            assert isEmpty : "a percentile of a partition does not stream";
            final long empty = isDouble ? Double.doubleToRawLongBits(Double.NaN) : Numbers.LONG_NULL;
            for (int i = 0; i < batch.count; i++) {
                Unsafe.putLong(output + ((long) i << 3), empty);
            }
            return batch.count;
        }
    }
}
