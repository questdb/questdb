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
import io.questdb.griffin.engine.functions.groupby.HaversineDistDegreeGroupByFunction;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;

/**
 * The kernels of the statistical aggregates over DOUBLE values: the moments (Welford's variance, Pebay's third and
 * fourth moments), covariance, correlation and the regressions over (y, x) pairs, the weighted mean and standard
 * deviations, vwap and the haversine path length, and {@link Grouping GROUPING()}. Each kernel keeps the state of the
 * legacy function it replaces, field for field and in the same arithmetic order, so a group's state and result are
 * the function's bit for bit: a row whose value is NaN or infinite contributes nothing, and the partial states of a
 * group merge by Chan's and Pebay's pairwise formulas. Two corrections make a merge exact where legacy's rounds: the
 * merge forms the products of counts in DOUBLE, where legacy's stddev() and corr() wrap a LONG, and partial states of
 * equal means keep that mean, where legacy's weighted average of the means can move it by a unit in the last place,
 * which makes later merges see a spread that the values do not have: the moments of equal values stay zero, so
 * skewness or corr() of them stays NULL whatever the split of the rows.
 * <p>
 * The kernels that share a state share its transitions, see {@link Update}, and differ in their finish alone. A kernel
 * over two or three arguments reads its input table, see {@link AggregateKernel}: the values of y then x, of a sample
 * then its weight, of a price then its volume, or of a latitude, a longitude and a timestamp.
 */
public enum AggregateStatisticsKernels implements AggregateKernel {
    Corr(Bivariate.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final double rows = Unsafe.getLong(state + 40);
                Unsafe.putDouble(output + ((long) i << 3), rows <= 1 ? Double.NaN
                        : Numbers.corrFromSums(Unsafe.getDouble(state + 32), Unsafe.getDouble(state + 8), Unsafe.getDouble(state + 24)));
            }
        }
    },
    CovarPop(Covariance.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long rows = Unsafe.getLong(state + 24);
                Unsafe.putDouble(output + ((long) i << 3), rows > 0 ? Unsafe.getDouble(state + 16) / rows : Double.NaN);
            }
        }
    },
    CovarSamp(Covariance.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long rows = Unsafe.getLong(state + 24);
                Unsafe.putDouble(output + ((long) i << 3), rows - 1 > 0 ? Unsafe.getDouble(state + 16) / (rows - 1) : Double.NaN);
            }
        }
    },
    HaversineDistDeg(Haversine.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                Unsafe.putDouble(output + ((long) i << 3), Unsafe.getDouble(state(states, offset, i) + 48));
            }
        }

        @Override
        public void interpolateBoundary(long left, long right, long boundary, boolean isEnd) {
            final long leftTimestamp = Unsafe.getLong(left + 40);
            final long rightTimestamp = Unsafe.getLong(right + 16);
            final long length = isEnd ? boundary - leftTimestamp : rightTimestamp - boundary;
            final long result = isEnd ? left : right;
            Unsafe.putDouble(result + 48, Unsafe.getDouble(result + 48) + (length * Haversine.gap(left, right)) / (rightTimestamp - leftTimestamp));
        }

        @Override
        public void interpolateGap(long result, long left, long right, long width) {
            final double lastLat = Unsafe.getDouble(left + 24);
            final double lastLon = Unsafe.getDouble(left + 32);
            final long lastTs = Unsafe.getLong(left + 40);
            Unsafe.putDouble(result + 48, (width * Haversine.gap(left, right)) / (Unsafe.getLong(right + 16) - lastTs));
            Haversine.point(result, lastLat, lastLon, lastTs);
            Haversine.point(result + 24, lastLat, lastLon, lastTs);
        }
    },
    KurtosisPop(Pebay4.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long n = Unsafe.getLong(state + 32);
                final double m2 = Unsafe.getDouble(state + 8);
                // a group of one value, or of equal values, has no kurtosis
                Unsafe.putDouble(output + ((long) i << 3), n < 1 || m2 == 0.0 ? Double.NaN : ((double) n) * Unsafe.getDouble(state + 24) / (m2 * m2) - 3.0);
            }
        }
    },
    KurtosisSamp(Pebay4.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long n = Unsafe.getLong(state + 32);
                final double m2 = Unsafe.getDouble(state + 8);
                double kurtosis = Double.NaN;
                if (n >= 4 && m2 != 0.0) {
                    final double nd = n;
                    final double g2 = nd * Unsafe.getDouble(state + 24) / (m2 * m2) - 3.0;
                    kurtosis = ((nd - 1) / ((nd - 2) * (nd - 3))) * ((nd + 1) * g2 + 6);
                }
                Unsafe.putDouble(output + ((long) i << 3), kurtosis);
            }
        }
    },
    RegrIntercept(Bivariate.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final double sumX = Unsafe.getDouble(state + 24);
                Unsafe.putDouble(output + ((long) i << 3), Unsafe.getLong(state + 40) <= 0 || sumX == 0 ? Double.NaN
                        : Unsafe.getDouble(state) - Unsafe.getDouble(state + 16) * (Unsafe.getDouble(state + 32) / sumX));
            }
        }
    },
    RegrR2(Bivariate.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final double sumX = Unsafe.getDouble(state + 24);
                final double sumY = Unsafe.getDouble(state + 8);
                final double sumXY = Unsafe.getDouble(state + 32);
                final double r2;
                if (Unsafe.getLong(state + 40) <= 0 || sumX == 0) {
                    r2 = Double.NaN;
                } else if (sumY == 0) {
                    // a constant y over varying x fits a horizontal line exactly
                    r2 = 1.0;
                } else {
                    r2 = (sumXY * sumXY) / (sumX * sumY);
                }
                Unsafe.putDouble(output + ((long) i << 3), r2);
            }
        }
    },
    RegrSlope(Bivariate.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final double sumX = Unsafe.getDouble(state + 24);
                Unsafe.putDouble(output + ((long) i << 3), Unsafe.getLong(state + 40) <= 0 || sumX == 0 ? Double.NaN : Unsafe.getDouble(state + 32) / sumX);
            }
        }
    },
    SkewnessPop(Pebay3.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long n = Unsafe.getLong(state + 24);
                final double m2 = Unsafe.getDouble(state + 8);
                // a group of one value, or of equal values, has no skewness
                Unsafe.putDouble(output + ((long) i << 3), n < 1 || m2 == 0.0 ? Double.NaN
                        : Math.sqrt((double) n) * Unsafe.getDouble(state + 16) / (m2 * Math.sqrt(m2)));
            }
        }
    },
    SkewnessSamp(Pebay3.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long n = Unsafe.getLong(state + 24);
                final double m2 = Unsafe.getDouble(state + 8);
                double skewness = Double.NaN;
                if (n >= 3 && m2 != 0.0) {
                    final double nd = n;
                    skewness = (nd * Math.sqrt(nd - 1.0) / (nd - 2.0)) * Unsafe.getDouble(state + 16) / (m2 * Math.sqrt(m2));
                }
                Unsafe.putDouble(output + ((long) i << 3), skewness);
            }
        }
    },
    StdDevPop(Welford.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long rows = Unsafe.getLong(state + 16);
                Unsafe.putDouble(output + ((long) i << 3), rows > 0 ? Math.sqrt(Unsafe.getDouble(state + 8) / rows) : Double.NaN);
            }
        }
    },
    StdDevSamp(Welford.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long rows = Unsafe.getLong(state + 16);
                Unsafe.putDouble(output + ((long) i << 3), rows - 1 > 0 ? Math.sqrt(Unsafe.getDouble(state + 8) / (rows - 1)) : Double.NaN);
            }
        }
    },
    VarPop(Welford.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long rows = Unsafe.getLong(state + 16);
                Unsafe.putDouble(output + ((long) i << 3), rows > 0 ? Unsafe.getDouble(state + 8) / rows : Double.NaN);
            }
        }
    },
    VarSamp(Welford.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final long rows = Unsafe.getLong(state + 16);
                Unsafe.putDouble(output + ((long) i << 3), rows - 1 > 0 ? Unsafe.getDouble(state + 8) / (rows - 1) : Double.NaN);
            }
        }
    },
    Vwap(VolumeWeighted.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                Unsafe.putDouble(output + ((long) i << 3), Unsafe.getDouble(state(states, offset, i)));
            }
        }
    },
    WeightedAvg(WeightedMean.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                Unsafe.putDouble(output + ((long) i << 3), Unsafe.getDouble(state) / Unsafe.getDouble(state + 8));
            }
        }
    },
    WeightedStdDevFreq(WeightedVariance.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final double divisor = Unsafe.getDouble(state) - 1;
                Unsafe.putDouble(output + ((long) i << 3), divisor <= 0.0 ? Double.NaN : Math.sqrt(Unsafe.getDouble(state + 24) / divisor));
            }
        }
    },
    WeightedStdDevRel(WeightedVariance.INSTANCE) {
        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = state(states, offset, i);
                final double wSum = Unsafe.getDouble(state);
                final double divisor = wSum - Unsafe.getDouble(state + 8) / wSum;
                Unsafe.putDouble(output + ((long) i << 3), divisor <= 0.0 ? Double.NaN : Math.sqrt(Unsafe.getDouble(state + 24) / divisor));
            }
        }
    };

    private final Update update;

    AggregateStatisticsKernels(Update update) {
        this.update = update;
    }

    @Override
    public void addRows(long state, long rows) {
        throw new UnsupportedOperationException(name() + " reads its arguments");
    }

    @Override
    public int argumentCount() {
        return update.argumentCount();
    }

    @Override
    public int argumentType() {
        return ColumnType.DOUBLE;
    }

    @Override
    public int argumentType(int index) {
        assert index < update.argumentCount();
        // haversine_dist_deg() reads the timestamp of each point after its latitude and longitude
        return index < 2 ? ColumnType.DOUBLE : ColumnType.TIMESTAMP;
    }

    @Override
    public void empty(long state) {
        update.empty(state);
    }

    @Override
    public void first(long states, long offset, long values, long rows, int count) {
        update.first(states, offset, values, rows, count);
    }

    @Override
    public boolean isRecurrent() {
        return true;
    }

    @Override
    public void merge(long destinations, long sources, long offset, int count) {
        update.merge(destinations, sources, offset, count);
    }

    @Override
    public void next(long states, long offset, long values, int count) {
        update.next(states, offset, values, count);
    }

    @Override
    public void reduce(long state, long values, int lo, int hi) {
        update.reduce(state, values, lo, hi);
    }

    @Override
    public int resultType() {
        return ColumnType.DOUBLE;
    }

    @Override
    public int stateSize() {
        return update.stateSize();
    }

    private static long input(long values, int index) {
        return Unsafe.getLong(values + ((long) index << 3));
    }

    private static long row(long rows, int i) {
        return Unsafe.getInt(rows + ((long) i << 2));
    }

    private static long state(long states, long offset, long i) {
        return Unsafe.getLong(states + (i << 3)) + offset;
    }

    /**
     * GROUPING() and GROUPING_ID() of a grouping set: the bitmask of the call's arguments the set rolls up, an INT that a
     * group takes from the set it belongs to as it starts, as legacy's {@code GroupingFunction} takes it. The kernel
     * reads no argument and takes the ordinal of the grouping set, see {@link AggregateKernel}. A group that no row
     * reached belongs to the set that rolls up every key, whose bitmask sets every argument's bit. The rows of a group
     * and the merge of partial states change nothing.
     */
    static final class Grouping implements AggregateKernel {
        private final IntList bitmasks;
        private final int rolledUp;

        /**
         * {@code bitmasks}: the bitmask of each grouping set, by ordinal; {@code rolledUp}: the bitmask of the set that
         * rolls up every key.
         */
        Grouping(IntList bitmasks, int rolledUp) {
            this.bitmasks = bitmasks;
            this.rolledUp = rolledUp;
        }

        @Override
        public void addRows(long state, long rows) {
        }

        @Override
        public int argumentType() {
            return ColumnType.UNDEFINED;
        }

        @Override
        public void empty(long state) {
            Unsafe.putInt(state, rolledUp);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                Unsafe.putInt(output + ((long) i << 2), Unsafe.getInt(state(states, offset, i)));
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            assert values != 0 : "a store of grouping sets supplies the ordinal of the set";
            final int bitmask = bitmasks.getQuick(Unsafe.getInt(values));
            for (int i = 0; i < count; i++) {
                Unsafe.putInt(state(states, offset, row(rows, i)), bitmask);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
        }

        @Override
        public void next(long states, long offset, long values, int count) {
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
        }

        @Override
        public int resultType() {
            return ColumnType.INT;
        }

        @Override
        public int stateSize() {
            return Integer.BYTES;
        }
    }

    /**
     * The transitions of one state of the statistical kernels, which the kernels that finish it differently share: a
     * group's start, the addition of rows and the merge of partial states, as the legacy function's
     * {@code computeFirst}, {@code computeNext} and {@code merge} make them, and the state of a group no row reached,
     * its {@code setEmpty}.
     */
    private abstract static class Update {
        abstract int argumentCount();

        abstract void empty(long state);

        abstract void first(long states, long offset, long values, long rows, int count);

        abstract void merge(long destinations, long sources, long offset, int count);

        abstract void next(long states, long offset, long values, int count);

        abstract void reduce(long state, long values, int lo, int hi);

        abstract int stateSize();
    }

    /**
     * Pairs of finite (y, x): the means of y and x and the sums of the squared deviations of y, of x and of their
     * products, and the pairs, laid out as meanY, Syy, meanX, Sxx, Sxy and the count, as corr() and the regressions
     * keep them.
     */
    private static final class Bivariate extends Update {
        static final Bivariate INSTANCE = new Bivariate();

        private static void add(long state, double y, double x) {
            if (Numbers.isFinite(y) && Numbers.isFinite(x)) {
                double meanY = Unsafe.getDouble(state);
                double sumY = Unsafe.getDouble(state + 8);
                double meanX = Unsafe.getDouble(state + 16);
                double sumX = Unsafe.getDouble(state + 24);
                double sumXY = Unsafe.getDouble(state + 32);
                final long count = Unsafe.getLong(state + 40) + 1;
                final double oldMeanY = meanY;
                meanY += (y - meanY) / count;
                sumY += (y - meanY) * (y - oldMeanY);
                final double oldMeanX = meanX;
                meanX += (x - meanX) / count;
                sumX += (x - meanX) * (x - oldMeanX);
                sumXY += (y - oldMeanY) * (x - meanX);
                Unsafe.putDouble(state, meanY);
                Unsafe.putDouble(state + 8, sumY);
                Unsafe.putDouble(state + 16, meanX);
                Unsafe.putDouble(state + 24, sumX);
                Unsafe.putDouble(state + 32, sumXY);
                Unsafe.putLong(state + 40, count);
            }
        }

        private static void start(long state) {
            Unsafe.putDouble(state, 0);
            Unsafe.putDouble(state + 8, 0);
            Unsafe.putDouble(state + 16, 0);
            Unsafe.putDouble(state + 24, 0);
            Unsafe.putDouble(state + 32, 0);
            Unsafe.putLong(state + 40, 0);
        }

        @Override
        int argumentCount() {
            return 2;
        }

        @Override
        void empty(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, Double.NaN);
            Unsafe.putDouble(state + 16, Double.NaN);
            Unsafe.putDouble(state + 24, Double.NaN);
            Unsafe.putDouble(state + 32, Double.NaN);
            Unsafe.putLong(state + 40, 0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            final long ys = input(values, 0);
            final long xs = input(values, 1);
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                start(state);
                add(state, Unsafe.getDouble(ys + (row << 3)), Unsafe.getDouble(xs + (row << 3)));
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                final long srcCount = Unsafe.getLong(source + 40);
                if (srcCount == 0) {
                    continue;
                }
                final long destCount = Unsafe.getLong(destination + 40);
                if (destCount == 0) {
                    Unsafe.copyMemory(source, destination, 48);
                    continue;
                }
                final double srcMeanY = Unsafe.getDouble(source);
                final double srcSumY = Unsafe.getDouble(source + 8);
                final double srcMeanX = Unsafe.getDouble(source + 16);
                final double srcSumX = Unsafe.getDouble(source + 24);
                final double srcSumXY = Unsafe.getDouble(source + 32);
                final double destMeanY = Unsafe.getDouble(destination);
                final double destSumY = Unsafe.getDouble(destination + 8);
                final double destMeanX = Unsafe.getDouble(destination + 16);
                final double destSumX = Unsafe.getDouble(destination + 24);
                final double destSumXY = Unsafe.getDouble(destination + 32);
                final long mergedCount = srcCount + destCount;
                final double deltaY = destMeanY - srcMeanY;
                final double deltaX = destMeanX - srcMeanX;
                final double weighting = ((double) srcCount * destCount) / mergedCount;
                Unsafe.putDouble(destination, deltaY == 0 ? destMeanY : (srcCount * srcMeanY + destCount * destMeanY) / mergedCount);
                Unsafe.putDouble(destination + 8, srcSumY + destSumY + (deltaY * deltaY) * weighting);
                Unsafe.putDouble(destination + 16, deltaX == 0 ? destMeanX : (srcCount * srcMeanX + destCount * destMeanX) / mergedCount);
                Unsafe.putDouble(destination + 24, srcSumX + destSumX + (deltaX * deltaX) * weighting);
                Unsafe.putDouble(destination + 32, srcSumXY + destSumXY + (deltaX * deltaY) * weighting);
                Unsafe.putLong(destination + 40, mergedCount);
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            final long ys = input(values, 0);
            final long xs = input(values, 1);
            for (int row = 0; row < count; row++) {
                add(state(states, offset, row), Unsafe.getDouble(ys + ((long) row << 3)), Unsafe.getDouble(xs + ((long) row << 3)));
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            final long ys = input(values, 0);
            final long xs = input(values, 1);
            double meanY = Unsafe.getDouble(state);
            double sumY = Unsafe.getDouble(state + 8);
            double meanX = Unsafe.getDouble(state + 16);
            double sumX = Unsafe.getDouble(state + 24);
            double sumXY = Unsafe.getDouble(state + 32);
            long count = Unsafe.getLong(state + 40);
            for (int row = lo; row < hi; row++) {
                final double y = Unsafe.getDouble(ys + ((long) row << 3));
                final double x = Unsafe.getDouble(xs + ((long) row << 3));
                if (Numbers.isFinite(y) && Numbers.isFinite(x)) {
                    count++;
                    final double oldMeanY = meanY;
                    meanY += (y - meanY) / count;
                    sumY += (y - meanY) * (y - oldMeanY);
                    final double oldMeanX = meanX;
                    meanX += (x - meanX) / count;
                    sumX += (x - meanX) * (x - oldMeanX);
                    sumXY += (y - oldMeanY) * (x - meanX);
                }
            }
            Unsafe.putDouble(state, meanY);
            Unsafe.putDouble(state + 8, sumY);
            Unsafe.putDouble(state + 16, meanX);
            Unsafe.putDouble(state + 24, sumX);
            Unsafe.putDouble(state + 32, sumXY);
            Unsafe.putLong(state + 40, count);
        }

        @Override
        int stateSize() {
            return 48;
        }
    }

    /**
     * Pairs of finite (y, x): the means of y and x, the sum of the products of their deviations and the pairs, as the
     * covariances keep them.
     */
    private static final class Covariance extends Update {
        static final Covariance INSTANCE = new Covariance();

        private static void add(long state, double y, double x) {
            if (Numbers.isFinite(y) && Numbers.isFinite(x)) {
                double meanY = Unsafe.getDouble(state);
                double meanX = Unsafe.getDouble(state + 8);
                double sumXY = Unsafe.getDouble(state + 16);
                final long count = Unsafe.getLong(state + 24) + 1;
                final double oldMeanY = meanY;
                meanY += (y - meanY) / count;
                meanX += (x - meanX) / count;
                sumXY += (y - oldMeanY) * (x - meanX);
                Unsafe.putDouble(state, meanY);
                Unsafe.putDouble(state + 8, meanX);
                Unsafe.putDouble(state + 16, sumXY);
                Unsafe.putLong(state + 24, count);
            }
        }

        @Override
        int argumentCount() {
            return 2;
        }

        @Override
        void empty(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, Double.NaN);
            Unsafe.putDouble(state + 16, Double.NaN);
            Unsafe.putLong(state + 24, 0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            final long ys = input(values, 0);
            final long xs = input(values, 1);
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                Unsafe.putDouble(state, 0);
                Unsafe.putDouble(state + 8, 0);
                Unsafe.putDouble(state + 16, 0);
                Unsafe.putLong(state + 24, 0);
                add(state, Unsafe.getDouble(ys + (row << 3)), Unsafe.getDouble(xs + (row << 3)));
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                final long srcCount = Unsafe.getLong(source + 24);
                if (srcCount == 0) {
                    continue;
                }
                final long destCount = Unsafe.getLong(destination + 24);
                if (destCount == 0) {
                    Unsafe.copyMemory(source, destination, 32);
                    continue;
                }
                final double srcMeanY = Unsafe.getDouble(source);
                final double srcMeanX = Unsafe.getDouble(source + 8);
                final double srcSumXY = Unsafe.getDouble(source + 16);
                final double destMeanY = Unsafe.getDouble(destination);
                final double destMeanX = Unsafe.getDouble(destination + 8);
                final double destSumXY = Unsafe.getDouble(destination + 16);
                final long mergedCount = srcCount + destCount;
                final double deltaY = destMeanY - srcMeanY;
                final double deltaX = destMeanX - srcMeanX;
                Unsafe.putDouble(destination, deltaY == 0 ? destMeanY : (srcCount * srcMeanY + destCount * destMeanY) / mergedCount);
                Unsafe.putDouble(destination + 8, deltaX == 0 ? destMeanX : (srcCount * srcMeanX + destCount * destMeanX) / mergedCount);
                Unsafe.putDouble(destination + 16, srcSumXY + destSumXY + (deltaY * deltaX) * ((double) srcCount * destCount / mergedCount));
                Unsafe.putLong(destination + 24, mergedCount);
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            final long ys = input(values, 0);
            final long xs = input(values, 1);
            for (int row = 0; row < count; row++) {
                add(state(states, offset, row), Unsafe.getDouble(ys + ((long) row << 3)), Unsafe.getDouble(xs + ((long) row << 3)));
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            final long ys = input(values, 0);
            final long xs = input(values, 1);
            double meanY = Unsafe.getDouble(state);
            double meanX = Unsafe.getDouble(state + 8);
            double sumXY = Unsafe.getDouble(state + 16);
            long count = Unsafe.getLong(state + 24);
            for (int row = lo; row < hi; row++) {
                final double y = Unsafe.getDouble(ys + ((long) row << 3));
                final double x = Unsafe.getDouble(xs + ((long) row << 3));
                if (Numbers.isFinite(y) && Numbers.isFinite(x)) {
                    count++;
                    final double oldMeanY = meanY;
                    meanY += (y - meanY) / count;
                    meanX += (x - meanX) / count;
                    sumXY += (y - oldMeanY) * (x - meanX);
                }
            }
            Unsafe.putDouble(state, meanY);
            Unsafe.putDouble(state + 8, meanX);
            Unsafe.putDouble(state + 16, sumXY);
            Unsafe.putLong(state + 24, count);
        }

        @Override
        int stateSize() {
            return 32;
        }
    }

    /**
     * The path through points (latitude, longitude, timestamp) in input order: its first and last valid points and its
     * length in km, as haversine_dist_deg() keeps them. A point whose coordinate is not finite or whose timestamp is NULL
     * ends no leg; until the path has a valid point, each point becomes its first and last. The path has no merge: the
     * call runs on one driver, as legacy plans it.
     */
    private static final class Haversine extends Update {
        static final Haversine INSTANCE = new Haversine();

        private static void add(long state, double lat, double lon, long timestamp) {
            final double lastLat = Unsafe.getDouble(state + 24);
            final double lastLon = Unsafe.getDouble(state + 32);
            if (Numbers.isFinite(lastLat) && Numbers.isFinite(lastLon) && Unsafe.getLong(state + 40) != Numbers.LONG_NULL) {
                if (Numbers.isFinite(lat) && Numbers.isFinite(lon) && timestamp != Numbers.LONG_NULL) {
                    Unsafe.putDouble(state + 48, HaversineDistDegreeGroupByFunction.calculateHaversineDistanceFromDegrees(lastLat, lastLon, lat, lon,
                            Unsafe.getDouble(state + 48)));
                    point(state + 24, lat, lon, timestamp);
                }
            } else {
                point(state, lat, lon, timestamp);
                point(state + 24, lat, lon, timestamp);
            }
        }

        /**
         * The length of the leg from the last point of the path at {@code left} to the first point of the path at
         * {@code right}.
         */
        private static double gap(long left, long right) {
            return HaversineDistDegreeGroupByFunction.calculateHaversineDistanceFromDegrees(Unsafe.getDouble(left + 24), Unsafe.getDouble(left + 32),
                    Unsafe.getDouble(right), Unsafe.getDouble(right + 8), 0);
        }

        private static void point(long address, double lat, double lon, long timestamp) {
            Unsafe.putDouble(address, lat);
            Unsafe.putDouble(address + 8, lon);
            Unsafe.putLong(address + 16, timestamp);
        }

        @Override
        int argumentCount() {
            return 3;
        }

        @Override
        void empty(long state) {
            point(state, Double.NaN, Double.NaN, Numbers.LONG_NULL);
            point(state + 24, Double.NaN, Double.NaN, Numbers.LONG_NULL);
            Unsafe.putDouble(state + 48, 0.0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            final long lats = input(values, 0);
            final long lons = input(values, 1);
            final long timestamps = input(values, 2);
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                final double lat = Unsafe.getDouble(lats + (row << 3));
                final double lon = Unsafe.getDouble(lons + (row << 3));
                final long timestamp = Unsafe.getLong(timestamps + (row << 3));
                point(state, lat, lon, timestamp);
                point(state + 24, lat, lon, timestamp);
                Unsafe.putDouble(state + 48, 0);
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            throw new AssertionError("haversine_dist_deg() runs on one driver, whose state merges with no other");
        }

        @Override
        void next(long states, long offset, long values, int count) {
            final long lats = input(values, 0);
            final long lons = input(values, 1);
            final long timestamps = input(values, 2);
            for (int row = 0; row < count; row++) {
                add(state(states, offset, row), Unsafe.getDouble(lats + ((long) row << 3)), Unsafe.getDouble(lons + ((long) row << 3)),
                        Unsafe.getLong(timestamps + ((long) row << 3)));
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            final long lats = input(values, 0);
            final long lons = input(values, 1);
            final long timestamps = input(values, 2);
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getDouble(lats + ((long) row << 3)), Unsafe.getDouble(lons + ((long) row << 3)), Unsafe.getLong(timestamps + ((long) row << 3)));
            }
        }

        @Override
        int stateSize() {
            return 56;
        }
    }

    /**
     * Finite values: their mean and the sums of the second, third and fourth powers of their deviations, and their
     * count, laid out as kurtosis keeps them, by Pebay's update and pairwise combine.
     */
    private static final class Pebay4 extends Update {
        static final Pebay4 INSTANCE = new Pebay4();

        @Override
        int argumentCount() {
            return 1;
        }

        @Override
        void empty(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, Double.NaN);
            Unsafe.putDouble(state + 16, Double.NaN);
            Unsafe.putDouble(state + 24, Double.NaN);
            Unsafe.putLong(state + 32, 0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                Unsafe.putDouble(state, 0);
                Unsafe.putDouble(state + 8, 0);
                Unsafe.putDouble(state + 16, 0);
                Unsafe.putDouble(state + 24, 0);
                Unsafe.putLong(state + 32, 0);
                reduce(state, values + (row << 3), 0, 1);
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                final long nB = Unsafe.getLong(source + 32);
                if (nB == 0) {
                    continue;
                }
                final long nA = Unsafe.getLong(destination + 32);
                if (nA == 0) {
                    Unsafe.copyMemory(source, destination, 40);
                    continue;
                }
                final double meanA = Unsafe.getDouble(destination);
                final double m2A = Unsafe.getDouble(destination + 8);
                final double m3A = Unsafe.getDouble(destination + 16);
                final double m4A = Unsafe.getDouble(destination + 24);
                final double meanB = Unsafe.getDouble(source);
                final double m2B = Unsafe.getDouble(source + 8);
                final double m3B = Unsafe.getDouble(source + 16);
                final double m4B = Unsafe.getDouble(source + 24);
                final double nAd = nA;
                final double nBd = nB;
                final double nd = nAd + nBd;
                final double delta = meanB - meanA;
                final double delta2 = delta * delta;
                final double delta3 = delta2 * delta;
                final double delta4 = delta3 * delta;
                Unsafe.putDouble(destination, delta == 0 ? meanA : (nAd * meanA + nBd * meanB) / nd);
                Unsafe.putDouble(destination + 8, m2A + m2B + delta2 * nAd * nBd / nd);
                Unsafe.putDouble(destination + 16, m3A + m3B
                        + delta3 * nAd * nBd * (nAd - nBd) / (nd * nd)
                        + 3 * delta * (nAd * m2B - nBd * m2A) / nd);
                Unsafe.putDouble(destination + 24, m4A + m4B
                        + delta4 * nAd * nBd * (nAd * nAd - nAd * nBd + nBd * nBd) / (nd * nd * nd)
                        + 6 * delta2 * (nAd * nAd * m2B + nBd * nBd * m2A) / (nd * nd)
                        + 4 * delta * (nAd * m3B - nBd * m3A) / nd);
                Unsafe.putLong(destination + 32, nA + nB);
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                reduce(state(states, offset, row), values + ((long) row << 3), 0, 1);
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            double mean = Unsafe.getDouble(state);
            double m2 = Unsafe.getDouble(state + 8);
            double m3 = Unsafe.getDouble(state + 16);
            double m4 = Unsafe.getDouble(state + 24);
            long n = Unsafe.getLong(state + 32);
            for (int row = lo; row < hi; row++) {
                final double value = Unsafe.getDouble(values + ((long) row << 3));
                if (Numbers.isFinite(value)) {
                    n++;
                    final double nd = n;
                    final double delta = value - mean;
                    final double deltaN = delta / nd;
                    final double deltaN2 = deltaN * deltaN;
                    final double term1 = delta * deltaN * (nd - 1);
                    // M4 reads the old M2 and M3, M3 the old M2
                    m4 = m4 + term1 * deltaN2 * (nd * nd - 3 * nd + 3) + 6 * deltaN2 * m2 - 4 * deltaN * m3;
                    m3 = m3 + term1 * deltaN * (nd - 2) - 3 * deltaN * m2;
                    m2 = m2 + term1;
                    mean = mean + deltaN;
                }
            }
            Unsafe.putDouble(state, mean);
            Unsafe.putDouble(state + 8, m2);
            Unsafe.putDouble(state + 16, m3);
            Unsafe.putDouble(state + 24, m4);
            Unsafe.putLong(state + 32, n);
        }

        @Override
        int stateSize() {
            return 40;
        }
    }

    /**
     * Finite values: their mean and the sums of the second and third powers of their deviations, and their count, laid
     * out as skewness keeps them, by Pebay's update and pairwise combine.
     */
    private static final class Pebay3 extends Update {
        static final Pebay3 INSTANCE = new Pebay3();

        @Override
        int argumentCount() {
            return 1;
        }

        @Override
        void empty(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, Double.NaN);
            Unsafe.putDouble(state + 16, Double.NaN);
            Unsafe.putLong(state + 24, 0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                Unsafe.putDouble(state, 0);
                Unsafe.putDouble(state + 8, 0);
                Unsafe.putDouble(state + 16, 0);
                Unsafe.putLong(state + 24, 0);
                reduce(state, values + (row << 3), 0, 1);
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                final long nB = Unsafe.getLong(source + 24);
                if (nB == 0) {
                    continue;
                }
                final long nA = Unsafe.getLong(destination + 24);
                if (nA == 0) {
                    Unsafe.copyMemory(source, destination, 32);
                    continue;
                }
                final double meanA = Unsafe.getDouble(destination);
                final double m2A = Unsafe.getDouble(destination + 8);
                final double m3A = Unsafe.getDouble(destination + 16);
                final double meanB = Unsafe.getDouble(source);
                final double m2B = Unsafe.getDouble(source + 8);
                final double m3B = Unsafe.getDouble(source + 16);
                final double nAd = nA;
                final double nBd = nB;
                final double nd = nAd + nBd;
                final double delta = meanB - meanA;
                final double delta2 = delta * delta;
                final double delta3 = delta2 * delta;
                Unsafe.putDouble(destination, delta == 0 ? meanA : (nAd * meanA + nBd * meanB) / nd);
                Unsafe.putDouble(destination + 8, m2A + m2B + delta2 * nAd * nBd / nd);
                Unsafe.putDouble(destination + 16, m3A + m3B
                        + delta3 * nAd * nBd * (nAd - nBd) / (nd * nd)
                        + 3 * delta * (nAd * m2B - nBd * m2A) / nd);
                Unsafe.putLong(destination + 24, nA + nB);
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                reduce(state(states, offset, row), values + ((long) row << 3), 0, 1);
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            double mean = Unsafe.getDouble(state);
            double m2 = Unsafe.getDouble(state + 8);
            double m3 = Unsafe.getDouble(state + 16);
            long n = Unsafe.getLong(state + 24);
            for (int row = lo; row < hi; row++) {
                final double value = Unsafe.getDouble(values + ((long) row << 3));
                if (Numbers.isFinite(value)) {
                    n++;
                    final double nd = n;
                    final double delta = value - mean;
                    final double deltaN = delta / nd;
                    final double term1 = delta * deltaN * (nd - 1);
                    // M3 reads the old M2
                    m3 = m3 + term1 * deltaN * (nd - 2) - 3 * deltaN * m2;
                    m2 = m2 + term1;
                    mean = mean + deltaN;
                }
            }
            Unsafe.putDouble(state, mean);
            Unsafe.putDouble(state + 8, m2);
            Unsafe.putDouble(state + 16, m3);
            Unsafe.putLong(state + 24, n);
        }

        @Override
        int stateSize() {
            return 32;
        }
    }

    /**
     * Prices of positive volumes, both finite: the volume-weighted price, the notional and the volume, as vwap()
     * keeps them.
     */
    private static final class VolumeWeighted extends Update {
        static final VolumeWeighted INSTANCE = new VolumeWeighted();

        private static void add(long state, double price, double volume) {
            if (Numbers.isFinite(price) && Numbers.isFinite(volume) && volume > 0.0d) {
                final double notional = Unsafe.getDouble(state + 8) + price * volume;
                final double volumes = Unsafe.getDouble(state + 16) + volume;
                Unsafe.putDouble(state + 8, notional);
                Unsafe.putDouble(state + 16, volumes);
                Unsafe.putDouble(state, notional / volumes);
            }
        }

        @Override
        int argumentCount() {
            return 2;
        }

        @Override
        void empty(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, 0);
            Unsafe.putDouble(state + 16, 0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            final long prices = input(values, 0);
            final long volumes = input(values, 1);
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                final double price = Unsafe.getDouble(prices + (row << 3));
                final double volume = Unsafe.getDouble(volumes + (row << 3));
                if (Numbers.isFinite(price) && Numbers.isFinite(volume) && volume > 0.0d) {
                    final double notional = price * volume;
                    Unsafe.putDouble(state, notional / volume);
                    Unsafe.putDouble(state + 8, notional);
                    Unsafe.putDouble(state + 16, volume);
                } else {
                    empty(state);
                }
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                final double srcNotional = Unsafe.getDouble(source + 8);
                final double srcVolume = Unsafe.getDouble(source + 16);
                if (Numbers.isFinite(srcNotional) && Numbers.isFinite(srcVolume) && srcVolume > 0.0d) {
                    final double notional = Unsafe.getDouble(destination + 8) + srcNotional;
                    final double volume = Unsafe.getDouble(destination + 16) + srcVolume;
                    Unsafe.putDouble(destination + 8, notional);
                    Unsafe.putDouble(destination + 16, volume);
                    Unsafe.putDouble(destination, notional / volume);
                }
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            final long prices = input(values, 0);
            final long volumes = input(values, 1);
            for (int row = 0; row < count; row++) {
                add(state(states, offset, row), Unsafe.getDouble(prices + ((long) row << 3)), Unsafe.getDouble(volumes + ((long) row << 3)));
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            final long prices = input(values, 0);
            final long volumes = input(values, 1);
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getDouble(prices + ((long) row << 3)), Unsafe.getDouble(volumes + ((long) row << 3)));
            }
        }

        @Override
        int stateSize() {
            return 24;
        }
    }

    /**
     * Samples of non-zero weights, both finite: the sum of the weighted samples and the sum of the weights, as
     * weighted_avg() keeps them. A merge adds the sums of both partial states.
     */
    private static final class WeightedMean extends Update {
        static final WeightedMean INSTANCE = new WeightedMean();

        private static void add(long state, double sample, double weight) {
            if (Numbers.isFinite(sample) && Numbers.isFinite(weight) && weight != 0.0) {
                Unsafe.putDouble(state, Unsafe.getDouble(state) + sample * weight);
                Unsafe.putDouble(state + 8, Unsafe.getDouble(state + 8) + weight);
            }
        }

        @Override
        int argumentCount() {
            return 2;
        }

        @Override
        void empty(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, 0.0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            final long samples = input(values, 0);
            final long weights = input(values, 1);
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                final double sample = Unsafe.getDouble(samples + (row << 3));
                final double weight = Unsafe.getDouble(weights + (row << 3));
                // the first product is stored as it is: 0.0 + -0.0 would lose its sign
                final boolean isValid = Numbers.isFinite(sample) && Numbers.isFinite(weight) && weight != 0.0;
                Unsafe.putDouble(state, isValid ? sample * weight : 0.0);
                Unsafe.putDouble(state + 8, isValid ? weight : 0.0);
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                Unsafe.putDouble(destination, Unsafe.getDouble(destination) + Unsafe.getDouble(source));
                Unsafe.putDouble(destination + 8, Unsafe.getDouble(destination + 8) + Unsafe.getDouble(source + 8));
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            final long samples = input(values, 0);
            final long weights = input(values, 1);
            for (int row = 0; row < count; row++) {
                add(state(states, offset, row), Unsafe.getDouble(samples + ((long) row << 3)), Unsafe.getDouble(weights + ((long) row << 3)));
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            final long samples = input(values, 0);
            final long weights = input(values, 1);
            double sum = Unsafe.getDouble(state);
            double weightSum = Unsafe.getDouble(state + 8);
            for (int row = lo; row < hi; row++) {
                final double sample = Unsafe.getDouble(samples + ((long) row << 3));
                final double weight = Unsafe.getDouble(weights + ((long) row << 3));
                if (Numbers.isFinite(sample) && Numbers.isFinite(weight) && weight != 0.0) {
                    sum += sample * weight;
                    weightSum += weight;
                }
            }
            Unsafe.putDouble(state, sum);
            Unsafe.putDouble(state + 8, weightSum);
        }

        @Override
        int stateSize() {
            return 16;
        }
    }

    /**
     * Samples of positive weights, both finite: the sums of the weights and of their squares, the weighted mean and the
     * weighted sum of squared deviations, as the weighted standard deviations keep them. A zero weight contributes
     * nothing, and a negative one makes the group NULL: every field NaN, which later rows and merges keep.
     */
    private static final class WeightedVariance extends Update {
        static final WeightedVariance INSTANCE = new WeightedVariance();

        private static void add(long state, double sample, double weight) {
            if (!Numbers.isFinite(sample) || !Numbers.isFinite(weight) || weight == 0.0) {
                return;
            }
            if (weight < 0.0) {
                nullify(state);
                return;
            }
            double wSum = Unsafe.getDouble(state);
            double wSum2 = Unsafe.getDouble(state + 8);
            double mean = Unsafe.getDouble(state + 16);
            double s = Unsafe.getDouble(state + 24);
            wSum += weight;
            wSum2 += weight * weight;
            final double meanOld = mean;
            mean += (weight / wSum) * (sample - meanOld);
            s += weight * (sample - meanOld) * (sample - mean);
            Unsafe.putDouble(state, wSum);
            Unsafe.putDouble(state + 8, wSum2);
            Unsafe.putDouble(state + 16, mean);
            Unsafe.putDouble(state + 24, s);
        }

        private static void nullify(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, Double.NaN);
            Unsafe.putDouble(state + 16, Double.NaN);
            Unsafe.putDouble(state + 24, Double.NaN);
        }

        @Override
        int argumentCount() {
            return 2;
        }

        @Override
        void empty(long state) {
            nullify(state);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            final long samples = input(values, 0);
            final long weights = input(values, 1);
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                final double sample = Unsafe.getDouble(samples + (row << 3));
                final double weight = Unsafe.getDouble(weights + (row << 3));
                if (!Numbers.isFinite(sample) || !Numbers.isFinite(weight) || weight == 0.0) {
                    Unsafe.putDouble(state, 0.0);
                    Unsafe.putDouble(state + 8, 0.0);
                    Unsafe.putDouble(state + 16, 0.0);
                    Unsafe.putDouble(state + 24, 0.0);
                } else if (weight < 0.0) {
                    nullify(state);
                } else {
                    Unsafe.putDouble(state, weight);
                    Unsafe.putDouble(state + 8, weight * weight);
                    Unsafe.putDouble(state + 16, sample);
                    Unsafe.putDouble(state + 24, 0.0);
                }
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                // weights are positive, so a weight sum is 0.0 only for a state of no rows, and NaN for a NULL one
                final double srcWsum = Unsafe.getDouble(source);
                final double destWsum = Unsafe.getDouble(destination);
                if (srcWsum == 0.0 || Double.isNaN(destWsum)) {
                    continue;
                }
                if (destWsum == 0.0 || Double.isNaN(srcWsum)) {
                    Unsafe.copyMemory(source, destination, 32);
                    continue;
                }
                final double srcWsum2 = Unsafe.getDouble(source + 8);
                final double srcMean = Unsafe.getDouble(source + 16);
                final double srcS = Unsafe.getDouble(source + 24);
                final double destWsum2 = Unsafe.getDouble(destination + 8);
                final double destMean = Unsafe.getDouble(destination + 16);
                final double destS = Unsafe.getDouble(destination + 24);
                final double meanDelta = srcMean - destMean;
                final double mergedWsum = srcWsum + destWsum;
                Unsafe.putDouble(destination, mergedWsum);
                Unsafe.putDouble(destination + 8, srcWsum2 + destWsum2);
                Unsafe.putDouble(destination + 16, meanDelta == 0 ? destMean : (srcWsum * srcMean + destWsum * destMean) / mergedWsum);
                Unsafe.putDouble(destination + 24, srcS + destS + (srcWsum * meanDelta) / mergedWsum * (destWsum * meanDelta));
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            final long samples = input(values, 0);
            final long weights = input(values, 1);
            for (int row = 0; row < count; row++) {
                add(state(states, offset, row), Unsafe.getDouble(samples + ((long) row << 3)), Unsafe.getDouble(weights + ((long) row << 3)));
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            final long samples = input(values, 0);
            final long weights = input(values, 1);
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getDouble(samples + ((long) row << 3)), Unsafe.getDouble(weights + ((long) row << 3)));
            }
        }

        @Override
        int stateSize() {
            return 32;
        }
    }

    /**
     * Finite values: their mean, the sum of their squared deviations and their count, as the standard deviations and
     * variances keep them, by Welford's update and Chan's pairwise combine.
     */
    private static final class Welford extends Update {
        static final Welford INSTANCE = new Welford();

        @Override
        int argumentCount() {
            return 1;
        }

        @Override
        void empty(long state) {
            Unsafe.putDouble(state, Double.NaN);
            Unsafe.putDouble(state + 8, Double.NaN);
            Unsafe.putLong(state + 16, 0);
        }

        @Override
        void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final long row = row(rows, i);
                final long state = state(states, offset, row);
                Unsafe.putDouble(state, 0);
                Unsafe.putDouble(state + 8, 0);
                Unsafe.putLong(state + 16, 0);
                reduce(state, values + (row << 3), 0, 1);
            }
        }

        @Override
        void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = state(destinations, offset, i);
                final long source = state(sources, offset, i);
                final long srcCount = Unsafe.getLong(source + 16);
                if (srcCount == 0) {
                    continue;
                }
                final long destCount = Unsafe.getLong(destination + 16);
                if (destCount == 0) {
                    Unsafe.copyMemory(source, destination, 24);
                    continue;
                }
                final double srcMean = Unsafe.getDouble(source);
                final double srcSum = Unsafe.getDouble(source + 8);
                final double destMean = Unsafe.getDouble(destination);
                final double destSum = Unsafe.getDouble(destination + 8);
                final long mergedCount = srcCount + destCount;
                final double delta = destMean - srcMean;
                Unsafe.putDouble(destination, delta == 0 ? destMean : (srcCount * srcMean + destCount * destMean) / mergedCount);
                Unsafe.putDouble(destination + 8, srcSum + destSum + (delta * delta) * ((double) srcCount * destCount / mergedCount));
                Unsafe.putLong(destination + 16, mergedCount);
            }
        }

        @Override
        void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                reduce(state(states, offset, row), values + ((long) row << 3), 0, 1);
            }
        }

        @Override
        void reduce(long state, long values, int lo, int hi) {
            double mean = Unsafe.getDouble(state);
            double sum = Unsafe.getDouble(state + 8);
            long count = Unsafe.getLong(state + 16);
            for (int row = lo; row < hi; row++) {
                final double value = Unsafe.getDouble(values + ((long) row << 3));
                if (Numbers.isFinite(value)) {
                    count++;
                    final double oldMean = mean;
                    mean += (value - mean) / count;
                    sum += (value - mean) * (value - oldMean);
                }
            }
            Unsafe.putDouble(state, mean);
            Unsafe.putDouble(state + 8, sum);
            Unsafe.putLong(state + 16, count);
        }

        @Override
        int stateSize() {
            return 24;
        }
    }
}
