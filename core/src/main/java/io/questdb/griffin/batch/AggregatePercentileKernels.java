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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.AggregateSequenceKernels.ResultArray;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByDoubleList;
import io.questdb.griffin.engine.groupby.GroupByLongList;
import io.questdb.std.DoubleList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * The hand-written kernels of the percentile families: percentile_cont(), percentile_disc() and their quantile_*
 * aliases over every value of a group, and approx_percentile() and approx_median() over a histogram of the values of a
 * LONG or a DOUBLE, see {@link StateHistogram}. Each keeps a group's values in the {@link StateHeap} of its
 * aggregation: the record holds the address of the group's list, histogram or entries, zero for a group that no value
 * other than NULL reached, which finishes to NULL.
 * <p>
 * The percentile of a call is a constant or a value of the execution, which the binder checked and each execution reads
 * as it opens, see {@link Percentiles}. An exact percentile outside [0, 1] is an error of the cell of each group that
 * has values, as legacy's function raises it when it reads such a group, and so is one of an array of approximate ones;
 * a single approximate one fails the execution as it opens, as legacy's function does.
 */
final class AggregatePercentileKernels {
    // legacy's lists start with room for 4 values
    private static final int LIST_INITIAL_CAPACITY = 4;

    private AggregatePercentileKernels() {
    }

    /**
     * approx_percentile() or approx_median() of a LONG or a DOUBLE, {@code argumentType}, in a histogram of
     * {@code precision} significant digits, at the one value of {@code percentiles}, which it takes, or at each of its
     * array: a single percentile outside [0, 1] fails the execution as it opens, at {@code position}, the function's,
     * as legacy's function does.
     */
    static AggregateKernel approxPercentile(int argumentType, Percentiles percentiles, int precision, int position, GroupByAllocator allocator) {
        return percentiles.isArray
                ? new MultiApproxPercentile(argumentType, percentiles, precision, allocator)
                : new ApproxPercentile(argumentType, percentiles, precision, position, allocator);
    }

    /**
     * percentile_cont() of a DOUBLE, or percentile_disc() of a DOUBLE or a LONG, at the one value of
     * {@code percentiles}, or at each of its array, which it takes.
     */
    static AggregateKernel percentile(boolean isContinuous, int argumentType, Percentiles percentiles, StateHeap heap) {
        if (percentiles.isArray) {
            return new MultiPercentileDouble(isContinuous, percentiles, heap);
        }
        return ColumnType.tagOf(argumentType) == ColumnType.LONG
                ? new PercentileDiscLong(percentiles, heap)
                : new PercentileDouble(isContinuous, percentiles, heap);
    }

    private static long stateOf(long states, int index, long offset) {
        return Unsafe.getLong(states + ((long) index << 3)) + offset;
    }

    /**
     * The percentile argument of a call: a constant or a value of the execution, such as a bind variable, which each
     * execution reads as it opens, as legacy's function reads it as it opens or reads a group; one percentile or an
     * array of them. A percentile outside [0, 1], or an array that is NULL or of more than one dimension, fails as
     * legacy's function reads a group, at the argument's position.
     */
    static final class Percentiles implements QuietCloseable {
        final boolean isArray;
        private final Function function;
        private final int position;
        private final DoubleList values = new DoubleList();
        // why no group with values has a result, null for percentiles within their range
        private @Nullable String failure;

        /**
         * Takes {@code function}, the argument at {@code position}.
         */
        Percentiles(Function function, int position) {
            this.function = function;
            this.isArray = ColumnType.isArray(function.getType());
            this.position = position;
        }

        @Override
        public void close() {
            Misc.free(function);
        }

        /**
         * Appends the group {@code index}, which has values, as failed, and returns true, when the percentiles are not
         * valid.
         */
        boolean appendFailure(int index, ColumnBuffer output) {
            if (failure == null) {
                return false;
            }
            output.appendFailedValue(index, position, failure);
            return true;
        }

        /**
         * The number of percentiles.
         */
        int count() {
            return values.size();
        }

        double get(int index) {
            return values.getQuick(index);
        }

        /**
         * Reads the percentiles of the execution, and tells once whether they are valid.
         */
        void open(SqlExecutionContext context) throws SqlException {
            function.init(null, context);
            values.clear();
            failure = null;
            if (!isArray) {
                values.add(function.getDouble(null));
            }
            try {
                if (isArray) {
                    final ArrayView percentiles = function.getArray(null);
                    final int count = SqlUtil.getPercentileCount(percentiles, position);
                    for (int i = 0; i < count; i++) {
                        values.add(percentiles.getDouble(i * percentiles.getStride(0)));
                    }
                }
                for (int i = 0, n = values.size(); i < n; i++) {
                    SqlUtil.validatePercentile(values.getQuick(i), position);
                }
            } catch (CairoException e) {
                failure = e.getFlyweightMessage().toString();
            }
        }

        /**
         * The one percentile, as it is.
         */
        double value() {
            assert !isArray;
            return values.getQuick(0);
        }
    }

    /**
     * approx_percentile() or approx_median() at one percentile: the address of the group's histogram, see
     * {@link ApproxPercentileKernel}, finished to the value at the percentile, NULL for a group that no value reached.
     * The histograms of LONG values of at most 2 digits merge by adding their counts, as legacy's merge; a group without
     * a histogram takes the other's.
     */
    private static final class ApproxPercentile extends ApproxPercentileKernel {
        private final int position;
        private final StateHistogram sourceHistogram;
        private double percentile;

        ApproxPercentile(int argumentType, Percentiles percentiles, int precision, int position, GroupByAllocator allocator) {
            super(argumentType, ColumnType.DOUBLE, percentiles, precision, allocator);
            this.position = position;
            sourceHistogram = new StateHistogram(precision, isDouble, allocator);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                Unsafe.putDouble(output + ((long) i << 3), ptr == 0 ? Double.NaN : histogram.of(ptr).getValueAtPercentile(percentile * 100));
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long sourcePtr = Unsafe.getLong(stateOf(sources, i, offset));
                if (sourcePtr == 0) {
                    continue;
                }
                final long destinationPtr = Unsafe.getLong(destination);
                if (destinationPtr == 0) {
                    Unsafe.putLong(destination, sourcePtr);
                } else {
                    histogram.of(destinationPtr).merge(sourceHistogram.of(sourcePtr));
                    Unsafe.putLong(destination, histogram.ptr());
                }
            }
        }

        @Override
        public void clearHeap() {
            super.clearHeap();
            sourceHistogram.reopen();
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            percentile = percentiles.value();
            if (Numbers.isNull(percentile) || percentile < 0 || percentile > 1) {
                throw SqlException.$(position, "percentile must be between 0.0 and 1.0");
            }
        }
    }

    /**
     * approx_percentile() or approx_median() of a LONG or a DOUBLE: the address of the group's histogram, legacy's HDR
     * histogram of {@code precision} significant digits in the heap, which skips NULL, and the infinities of a DOUBLE,
     * as legacy's function does, and fails at a value it cannot record, with legacy's message.
     */
    private abstract static class ApproxPercentileKernel extends AggregateSetKernels.HeapKernel implements QuietCloseable {
        final StateHistogram histogram;
        final boolean isDouble;
        final Percentiles percentiles;

        ApproxPercentileKernel(int argumentType, int resultType, Percentiles percentiles, int precision, GroupByAllocator allocator) {
            super(argumentType, resultType, Long.BYTES);
            this.percentiles = percentiles;
            isDouble = ColumnType.tagOf(argumentType) == ColumnType.DOUBLE;
            histogram = new StateHistogram(precision, isDouble, allocator);
        }

        @Override
        public void close() {
            Misc.free(percentiles);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            if (isDouble) {
                for (int row = 0; row < count; row++) {
                    addDouble(stateOf(states, row, offset), Unsafe.getDouble(values + ((long) row << 3)));
                }
            } else {
                for (int row = 0; row < count; row++) {
                    addLong(stateOf(states, row, offset), Unsafe.getLong(values + ((long) row << 3)));
                }
            }
        }

        @Override
        public void clearHeap() {
            histogram.reopen();
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) throws SqlException {
            percentiles.open(context);
            clearHeap();
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            if (isDouble) {
                for (int row = lo; row < hi; row++) {
                    addDouble(state, Unsafe.getDouble(values + ((long) row << 3)));
                }
            } else {
                for (int row = lo; row < hi; row++) {
                    addLong(state, Unsafe.getLong(values + ((long) row << 3)));
                }
            }
        }

        private void addDouble(long state, double value) {
            if (Numbers.isFinite(value)) {
                histogram.of(Unsafe.getLong(state)).recordDouble(value);
                Unsafe.putLong(state, histogram.ptr());
            }
        }

        private void addLong(long state, long value) {
            if (value != Numbers.LONG_NULL) {
                histogram.of(Unsafe.getLong(state)).recordLong(value);
                Unsafe.putLong(state, histogram.ptr());
            }
        }
    }

    /**
     * approx_percentile() at each of an array of percentiles, a one-dimensional DOUBLE array of the values at them, see
     * {@link ApproxPercentileKernel}. Legacy's function keeps its histograms where no merge reaches them, so the family
     * runs on one driver.
     */
    private static final class MultiApproxPercentile extends ApproxPercentileKernel {
        private final ResultArray result;

        MultiApproxPercentile(int argumentType, Percentiles percentiles, int precision, GroupByAllocator allocator) {
            super(argumentType, ResultArray.TYPE, percentiles, precision, allocator);
            result = new ResultArray(allocator);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException("approx_percentile() appends its array results to a buffer");
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                if (ptr == 0) {
                    output.appendArray(ArrayConstant.NULL);
                    continue;
                }
                if (percentiles.appendFailure(i, output)) {
                    continue;
                }
                final int percentileCount = percentiles.count();
                final long values = result.values(percentileCount);
                histogram.of(ptr);
                for (int j = 0; j < percentileCount; j++) {
                    Unsafe.putDouble(values + ((long) j << 3), histogram.getValueAtPercentile(percentiles.get(j) * 100));
                }
                output.appendArray(result.view());
            }
        }

        @Override
        public void clearHeap() {
            super.clearHeap();
            result.reset();
        }
    }

    /**
     * percentile_cont() or percentile_disc() of a DOUBLE at each of an array of percentiles, see
     * {@link PercentileDoubleKernel}, finished to a one-dimensional DOUBLE array of the values at the percentiles, which
     * selects them in the list.
     */
    private static final class MultiPercentileDouble extends PercentileDoubleKernel {
        private final ResultArray result;
        private int[] indices = new int[2];

        MultiPercentileDouble(boolean isContinuous, Percentiles percentiles, StateHeap heap) {
            super(isContinuous, ResultArray.TYPE, percentiles, heap);
            result = new ResultArray(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                if (ptr == 0) {
                    output.appendArray(ArrayConstant.NULL);
                    continue;
                }
                if (percentiles.appendFailure(i, output)) {
                    continue;
                }
                final int percentileCount = percentiles.count();
                final GroupByDoubleList list = listA.of(ptr);
                final long values = result.values(percentileCount);
                if (isContinuous) {
                    finishContinuous(list, percentileCount, values);
                } else {
                    finishDiscrete(list, percentileCount, values);
                }
                output.appendArray(result.view());
            }
        }

        @Override
        public void clearHeap() {
            result.reset();
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            clearHeap();
        }

        private void ensureIndices(int count) {
            if (indices.length < count) {
                indices = new int[count];
            }
        }

        /**
         * Selects the values below and above the position of each percentile, each index once and in order, as
         * legacy's function selects them, and interpolates between them.
         */
        private void finishContinuous(GroupByDoubleList list, int percentileCount, long values) {
            final int size = list.size();
            ensureIndices(2 * percentileCount);
            int indexCount = 0;
            for (int i = 0; i < percentileCount; i++) {
                final double position = percentiles.get(i) * (size - 1);
                final int lowerIndex = (int) Math.floor(position);
                final int upperIndex = (int) Math.ceil(position);
                indices[indexCount++] = lowerIndex;
                if (lowerIndex != upperIndex) {
                    indices[indexCount++] = upperIndex;
                }
            }
            Arrays.sort(indices, 0, indexCount);
            int unique = 0;
            for (int i = 0; i < indexCount; i++) {
                if (unique == 0 || indices[unique - 1] != indices[i]) {
                    indices[unique++] = indices[i];
                }
            }
            list.quickSelectMultiple(0, size - 1, indices, 0, unique);
            for (int i = 0; i < percentileCount; i++) {
                final double position = percentiles.get(i) * (size - 1);
                final int lowerIndex = (int) Math.floor(position);
                final int upperIndex = (int) Math.ceil(position);
                Unsafe.putDouble(values + ((long) i << 3), lowerIndex == upperIndex ? list.getQuick(lowerIndex)
                        : SqlUtil.interpolatePercentile(list.getQuick(lowerIndex), list.getQuick(upperIndex), position - lowerIndex));
            }
        }

        private void finishDiscrete(GroupByDoubleList list, int percentileCount, long values) {
            final int size = list.size();
            ensureIndices(percentileCount);
            for (int i = 0; i < percentileCount; i++) {
                indices[i] = (int) SqlUtil.getPercentileDiscIndex(percentiles.get(i), size);
            }
            Arrays.sort(indices, 0, percentileCount);
            list.quickSelectMultiple(0, size - 1, indices, 0, percentileCount);
            for (int i = 0; i < percentileCount; i++) {
                Unsafe.putDouble(values + ((long) i << 3), list.getQuick((int) SqlUtil.getPercentileDiscIndex(percentiles.get(i), size)));
            }
        }
    }

    /**
     * percentile_disc() of a LONG, see {@link PercentileDouble}: NULL values skipped.
     */
    private static final class PercentileDiscLong extends AggregateSetKernels.HeapKernel implements QuietCloseable {
        private final GroupByLongList listA;
        private final GroupByLongList listB;
        private final Percentiles percentiles;

        PercentileDiscLong(Percentiles percentiles, StateHeap heap) {
            super(ColumnType.LONG, ColumnType.LONG, Long.BYTES);
            this.percentiles = percentiles;
            listA = new GroupByLongList(LIST_INITIAL_CAPACITY, Numbers.LONG_NULL);
            listB = new GroupByLongList(LIST_INITIAL_CAPACITY, Numbers.LONG_NULL);
            listA.setAllocator(heap.allocator());
            listB.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException("percentile_disc() can fail to finish a group, see finish(..., ColumnBuffer)");
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                if (ptr == 0) {
                    output.appendLong(Numbers.LONG_NULL);
                    continue;
                }
                if (percentiles.appendFailure(i, output)) {
                    continue;
                }
                final GroupByLongList list = listA.of(ptr);
                final int size = list.size();
                final int index = (int) SqlUtil.getPercentileDiscIndex(percentiles.get(0), size);
                list.quickSelect(0, size - 1, index);
                output.appendLong(list.getQuick(index));
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long sourcePtr = Unsafe.getLong(stateOf(sources, i, offset));
                if (sourcePtr == 0) {
                    continue;
                }
                final long destinationPtr = Unsafe.getLong(destination);
                if (destinationPtr == 0) {
                    Unsafe.putLong(destination, sourcePtr);
                    continue;
                }
                listA.of(destinationPtr);
                listB.of(sourcePtr);
                // the larger list takes the smaller one's values, as legacy's merge appends them
                Unsafe.putLong(destination, listA.size() > listB.size() ? listA.add(listB) : listB.add(listA));
            }
        }

        @Override
        public void close() {
            Misc.free(percentiles);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) throws SqlException {
            percentiles.open(context);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        private void add(long state, long value) {
            if (value != Numbers.LONG_NULL) {
                listA.of(Unsafe.getLong(state)).add(value);
                Unsafe.putLong(state, listA.ptr());
            }
        }
    }

    /**
     * percentile_cont() or percentile_disc() of a DOUBLE at one percentile, see {@link PercentileDoubleKernel}.
     */
    private static final class PercentileDouble extends PercentileDoubleKernel {
        private final int[] indices = new int[2];

        PercentileDouble(boolean isContinuous, Percentiles percentiles, StateHeap heap) {
            super(isContinuous, ColumnType.DOUBLE, percentiles, heap);
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                if (ptr == 0) {
                    output.appendDouble(Double.NaN);
                    continue;
                }
                if (percentiles.appendFailure(i, output)) {
                    continue;
                }
                final GroupByDoubleList list = listA.of(ptr);
                output.appendDouble(isContinuous ? continuous(list, percentiles.get(0)) : discrete(list, percentiles.get(0)));
            }
        }

        private double continuous(GroupByDoubleList list, double percentile) {
            final int size = list.size();
            final double position = percentile * (size - 1);
            final int lowerIndex = (int) Math.floor(position);
            final int upperIndex = (int) Math.ceil(position);
            if (lowerIndex == upperIndex) {
                list.quickSelect(0, size - 1, lowerIndex);
                return list.getQuick(lowerIndex);
            }
            indices[0] = lowerIndex;
            indices[1] = upperIndex;
            list.quickSelectMultiple(0, size - 1, indices, 0, 2);
            return SqlUtil.interpolatePercentile(list.getQuick(lowerIndex), list.getQuick(upperIndex), position - lowerIndex);
        }

        private double discrete(GroupByDoubleList list, double percentile) {
            final int size = list.size();
            final int index = (int) SqlUtil.getPercentileDiscIndex(percentile, size);
            list.quickSelect(0, size - 1, index);
            return list.getQuick(index);
        }
    }

    /**
     * percentile_cont() or percentile_disc() of a DOUBLE: the address of the list of the group's finite values, legacy's
     * list, which merges by appending the smaller list to the larger, finished by selecting the values at the
     * percentile's place in the list, which reorders it, as legacy's function does. Values that compare equal but differ,
     * -0.0 and 0.0, take their places in the list by their order, so the result of a parallel aggregation picks one or
     * the other by the order of the merges, as legacy's parallel aggregation does.
     */
    private abstract static class PercentileDoubleKernel extends AggregateSetKernels.HeapKernel implements QuietCloseable {
        final boolean isContinuous;
        final GroupByDoubleList listA;
        final Percentiles percentiles;
        private final GroupByDoubleList listB;

        PercentileDoubleKernel(boolean isContinuous, int resultType, Percentiles percentiles, StateHeap heap) {
            super(ColumnType.DOUBLE, resultType, Long.BYTES);
            this.isContinuous = isContinuous;
            this.percentiles = percentiles;
            listA = new GroupByDoubleList(LIST_INITIAL_CAPACITY, Double.NaN);
            listB = new GroupByDoubleList(LIST_INITIAL_CAPACITY, Double.NaN);
            listA.setAllocator(heap.allocator());
            listB.setAllocator(heap.allocator());
        }

        @Override
        public void close() {
            Misc.free(percentiles);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException("percentile_cont() and percentile_disc() can fail to finish a group, see finish(..., ColumnBuffer)");
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long sourcePtr = Unsafe.getLong(stateOf(sources, i, offset));
                if (sourcePtr == 0) {
                    continue;
                }
                final long destinationPtr = Unsafe.getLong(destination);
                if (destinationPtr == 0) {
                    Unsafe.putLong(destination, sourcePtr);
                    continue;
                }
                listA.of(destinationPtr);
                listB.of(sourcePtr);
                // the larger list takes the smaller one's values, as legacy's merge appends them
                Unsafe.putLong(destination, listA.size() > listB.size() ? listA.add(listB) : listB.add(listA));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), Unsafe.getDouble(values + ((long) row << 3)));
            }
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) throws SqlException {
            percentiles.open(context);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getDouble(values + ((long) row << 3)));
            }
        }

        private void add(long state, double value) {
            if (Numbers.isFinite(value)) {
                listA.of(Unsafe.getLong(state)).add(value);
                Unsafe.putLong(state, listA.ptr());
            }
        }
    }
}
