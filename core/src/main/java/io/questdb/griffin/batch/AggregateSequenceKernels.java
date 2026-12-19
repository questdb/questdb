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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.arr.FlatArrayView;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.groupby.SparklineGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByCharSink;
import io.questdb.griffin.engine.groupby.GroupByUtf8Sink;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

/**
 * The hand-written kernels of the families whose result follows the values of a group's rows in their order:
 * string_agg(), array_agg(), sparkline(), twap(), isOrdered() and array_elem_avg/max/min/sum(). Each reproduces the
 * legacy function's transitions over the {@link StateHeap} of its aggregation, so a group's record holds the fixed part
 * of its state and pointers into the heap, and no value reaches the Java heap.
 * <p>
 * array_agg(), sparkline() and twap() keep each value with the token of its row, see
 * {@link AggregateKernel#readsOrder()}, in a buffer of entries whose first long is the token, and sort a group's entries
 * by token, stably, when they finish it: the partial states of drivers that read the rows of a table in any split merge
 * by appending one's entries to the other's and finish to the values of all the rows in table order, as legacy's
 * serial function reads them. A serial aggregation appends its entries in token order, which the sort only checks.
 */
final class AggregateSequenceKernels {
    static final AggregateKernel IS_ORDERED_IPV4 = new IsOrderedIPv4();
    static final AggregateKernel IS_ORDERED_LONG = new IsOrderedLong();
    // the header of a buffer of entries: their count and its capacity in entries, a long each
    private static final long ENTRIES_HEADER = 2 * Long.BYTES;
    private static final long ENTRIES_INITIAL_CAPACITY = 16;
    private static final int TWAP_STRIDE = 3 * Long.BYTES;
    // an entry of a token and a value, a long each
    private static final int VALUE_STRIDE = 2 * Long.BYTES;

    private AggregateSequenceKernels() {
    }

    /**
     * array_agg() of a DOUBLE, or of a DOUBLE array of type {@code argumentType}.
     */
    static AggregateKernel arrayAgg(int argumentType, CairoConfiguration configuration, StateHeap heap) {
        return ColumnType.isArray(argumentType) ? new ArrayAggArray(argumentType, configuration, heap) : new ArrayAggDouble(configuration, heap);
    }

    /**
     * array_elem_avg(), array_elem_max(), array_elem_min() or array_elem_sum() of a DOUBLE array of type
     * {@code argumentType}, whose dimensions the binder checked are known.
     */
    static AggregateKernel arrayElem(AggregateLowering.Family family, int argumentType, CairoConfiguration configuration, StateHeap heap) {
        return switch (family) {
            case ARRAY_ELEM_AVG -> new ArrayElemAvg(argumentType, configuration, heap);
            case ARRAY_ELEM_MAX -> new ArrayElemExtreme(argumentType, true, configuration, heap);
            case ARRAY_ELEM_MIN -> new ArrayElemExtreme(argumentType, false, configuration, heap);
            case ARRAY_ELEM_SUM -> new ArrayElemSum(argumentType, configuration, heap);
            default -> throw new AssertionError(family + " is no array_elem family");
        };
    }

    /**
     * sparkline() of a DOUBLE: over the bounds {@code min} and {@code max}, NaN for the bounds of the values, and
     * {@code width} characters when {@code hasWidth}, see {@link Sparkline}.
     */
    static AggregateKernel sparkline(double min, double max, boolean hasWidth, int width, int position, int widthPosition, CairoConfiguration configuration,
                                     StateHeap heap) {
        return new Sparkline(min, max, hasWidth, width, position, widthPosition, configuration.getStrFunctionMaxBufferLength() / 3, heap);
    }

    /**
     * string_agg() of a STRING or a VARCHAR joined with {@code delimiter}; {@code position} places the error of a STRING
     * result past its size limit.
     */
    static AggregateKernel stringAgg(int argumentType, char delimiter, int position, CairoConfiguration configuration, StateHeap heap) {
        return ColumnType.tagOf(argumentType) == ColumnType.STRING
                ? new StringAggString(delimiter, position, configuration.getStrFunctionMaxBufferLength(), heap)
                : new StringAggVarchar(delimiter, heap);
    }

    /**
     * twap() of a DOUBLE price over the TIMESTAMP of type {@code timestampType}.
     */
    static AggregateKernel twap(int timestampType, StateHeap heap) {
        return new Twap(timestampType, heap);
    }

    private static long stateOf(long states, int index, long offset) {
        return Unsafe.getLong(states + ((long) index << 3)) + offset;
    }

    /**
     * array_agg() of a DOUBLE array: the elements of the group's arrays in the order of the rows, each array's elements
     * in row-major order. NULL and empty arrays add nothing.
     */
    private static final class ArrayAggArray extends ArrayAggKernel {
        private final BorrowedArray array = new BorrowedArray();

        ArrayAggArray(int argumentType, CairoConfiguration configuration, StateHeap heap) {
            super(argumentType, configuration, heap);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            final long arrays = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), Unsafe.getLong(tokens + ((long) row << 3)), AggregateArguments.arrayAt(arrays, row, array));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            final long arrays = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(tokens + ((long) row << 3)), AggregateArguments.arrayAt(arrays, row, array));
            }
        }

        private void add(long state, long token, ArrayView value) {
            if (value.isNull()) {
                return;
            }
            final int length = value.getFlatViewLength();
            if (length == 0) {
                return;
            }
            final long count = count(Unsafe.getLong(state));
            checkCount(count + length);
            final long ptr = reserve(Unsafe.getLong(state), length);
            // an array of a column or a computed one is laid out flat, in row-major order
            final FlatArrayView flat = value.flatView();
            final int flatOffset = value.getFlatViewOffset();
            long entry = entry(ptr, count);
            for (int i = 0; i < length; i++, entry += VALUE_STRIDE) {
                Unsafe.putLong(entry, token);
                Unsafe.putDouble(entry + Long.BYTES, flat.getDoubleAtAbsIndex(flatOffset + i));
            }
            Unsafe.putLong(ptr, count + length);
            Unsafe.putLong(state, ptr);
        }
    }

    /**
     * array_agg() of a DOUBLE: the group's values, NULL included, in the order of the rows.
     */
    private static final class ArrayAggDouble extends ArrayAggKernel {
        ArrayAggDouble(CairoConfiguration configuration, StateHeap heap) {
            super(ColumnType.DOUBLE, configuration, heap);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            final long doubles = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), Unsafe.getLong(tokens + ((long) row << 3)), Unsafe.getDouble(doubles + ((long) row << 3)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            final long doubles = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(tokens + ((long) row << 3)), Unsafe.getDouble(doubles + ((long) row << 3)));
            }
        }

        private void add(long state, long token, double value) {
            final long ptr = Unsafe.getLong(state);
            final long count = count(ptr);
            // legacy's function checks the size from the group's second value on
            if (count > 0) {
                checkCount(count + 1);
            }
            final long target = reserve(ptr, 1);
            final long entry = entry(target, count);
            Unsafe.putLong(entry, token);
            Unsafe.putDouble(entry + Long.BYTES, value);
            Unsafe.putLong(target, count + 1);
            Unsafe.putLong(state, target);
        }
    }

    /**
     * array_agg(): the group's values with the tokens of their rows, a one-dimensional DOUBLE array of them in token
     * order, NULL for a group without values, as legacy's function finishes it, and the error legacy raises past the
     * configured array size.
     */
    private abstract static class ArrayAggKernel extends OrderedKernel {
        private final int maxCount;
        private final ResultArray result;

        ArrayAggKernel(int argumentType, CairoConfiguration configuration, StateHeap heap) {
            super(argumentType, ResultArray.TYPE, VALUE_STRIDE, heap);
            this.maxCount = Math.min(configuration.maxArrayElementCount(), Integer.MAX_VALUE / Double.BYTES);
            this.result = new ResultArray(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                if (ptr == 0) {
                    output.appendArray(ArrayConstant.NULL);
                    continue;
                }
                final int length = (int) count(ptr);
                final long entries = sorted(ptr);
                final long values = result.values(length);
                for (int j = 0; j < length; j++) {
                    Unsafe.putDouble(values + ((long) j << 3), Unsafe.getDouble(entries + (long) j * VALUE_STRIDE + Long.BYTES));
                }
                output.appendArray(result.view());
            }
        }

        @Override
        public int mapValueSize() {
            // the buffer's address, the descriptor buffer's address, count and capacity, and the last frame
            return 5 * Long.BYTES;
        }

        @Override
        public void clearHeap() {
            result.reset();
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) {
            clearHeap();
        }

        @Override
        void checkCount(long count) {
            if (count > maxCount) {
                throw CairoException.nonCritical().put("array_agg: array size exceeds configured maximum [maxArrayElementCount=").put(maxCount).put(']');
            }
        }
    }

    /**
     * array_elem_avg(): the Kahan sum of the finite values at each position, its compensation and the count of the
     * values, finished to their mean, NaN where no value reached the position.
     */
    private static final class ArrayElemAvg extends ArrayElemKernel {
        private static final long COMPENSATION = 4 * Long.BYTES;
        private static final long COUNTS = 3 * Long.BYTES;
        private long compensations;
        private long counts;

        ArrayElemAvg(int argumentType, CairoConfiguration configuration, StateHeap heap) {
            super(argumentType, 5 * Long.BYTES, configuration, heap);
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long state = stateOf(states, i, offset);
                final long ptr = Unsafe.getLong(state);
                if (ptr == 0) {
                    output.appendArray(ArrayConstant.NULL);
                    continue;
                }
                final int flatCardinality = (int) Unsafe.getLong(state + Long.BYTES);
                final long averages = scratch(headerSize + (long) flatCardinality * Double.BYTES);
                // the compact block of the group with the mean at each position
                Vect.memcpy(averages, ptr, headerSize);
                final long sums = ptr + headerSize;
                final long countPtr = Unsafe.getLong(state + COUNTS);
                for (int j = 0; j < flatCardinality; j++) {
                    final double sum = Unsafe.getDouble(sums + ((long) j << 3));
                    final long rows = Unsafe.getLong(countPtr + ((long) j << 3));
                    Unsafe.putDouble(averages + headerSize + ((long) j << 3), Numbers.isFinite(sum) && rows > 0 ? sum / rows : Double.NaN);
                }
                output.appendArray(ArrayTypeDriver.getCompactPlainValue(averages, type, nDims, result));
            }
        }

        @Override
        void accumulate(long dataPtr, int accFi, double inputVal) {
            final long addr = dataPtr + ((long) accFi << 3);
            final double accVal = Unsafe.getDouble(addr);
            if (Numbers.isFinite(accVal)) {
                final long compAddr = compensations + ((long) accFi << 3);
                final double c = Unsafe.getDouble(compAddr);
                final double y = inputVal - c;
                final double t = accVal + y;
                Unsafe.putDouble(compAddr, (t - accVal) - y);
                Unsafe.putDouble(addr, t);
            } else {
                Unsafe.putDouble(addr, inputVal);
            }
            final long countAddr = counts + ((long) accFi << 3);
            Unsafe.putLong(countAddr, Unsafe.getLong(countAddr) + 1);
        }

        @Override
        void beforeAccumulate(long state) {
            counts = Unsafe.getLong(state + COUNTS);
            compensations = Unsafe.getLong(state + COMPENSATION);
        }

        @Override
        void onShapeGrow(long state, int oldFlatCardinality, long newCapacity, boolean needsRemap) {
            Unsafe.putLong(state + COUNTS, grow(Unsafe.getLong(state + COUNTS), oldFlatCardinality, newCapacity, needsRemap));
            Unsafe.putLong(state + COMPENSATION, grow(Unsafe.getLong(state + COMPENSATION), oldFlatCardinality, newCapacity, needsRemap));
        }

        @Override
        void onStart(long state, int flatCardinality, int capacity) {
            final long dataPtr = Unsafe.getLong(state) + headerSize;
            final long countPtr = allocator.malloc((long) capacity * Long.BYTES);
            for (int i = 0; i < flatCardinality; i++) {
                Unsafe.putLong(countPtr + ((long) i << 3), Numbers.isFinite(Unsafe.getDouble(dataPtr + ((long) i << 3))) ? 1 : 0);
            }
            fill(countPtr, flatCardinality, capacity, 0);
            Unsafe.putLong(state + COUNTS, countPtr);
            final long compPtr = allocator.malloc((long) capacity * Double.BYTES);
            fill(compPtr, 0, capacity, 0);
            Unsafe.putLong(state + COMPENSATION, compPtr);
        }
    }

    /**
     * array_elem_max() or array_elem_min(): the extreme of the finite values at each position.
     */
    private static final class ArrayElemExtreme extends ArrayElemKernel {
        private final boolean isMax;

        ArrayElemExtreme(int argumentType, boolean isMax, CairoConfiguration configuration, StateHeap heap) {
            super(argumentType, 3 * Long.BYTES, configuration, heap);
            this.isMax = isMax;
        }

        @Override
        void accumulate(long dataPtr, int accFi, double inputVal) {
            final long addr = dataPtr + ((long) accFi << 3);
            final double accVal = Unsafe.getDouble(addr);
            Unsafe.putDouble(addr, !Numbers.isFinite(accVal) ? inputVal : isMax ? Math.max(accVal, inputVal) : Math.min(accVal, inputVal));
        }
    }

    /**
     * array_elem_*(): the accumulator of a group, a compact array block of the shape that covers each dimension of the
     * group's arrays, its flat size and its capacity, and the family's buffers past them, in the record, and the result
     * of the argument's type. The record of a group without a value other than a NULL or empty array is zero, the NULL
     * result. The transitions are legacy's, which reads the arrays of the group in input order, so the family runs on one
     * driver: a value replaces a position that holds no finite value, and a position the shape grows by holds NaN.
     */
    private abstract static class ArrayElemKernel extends AggregateSetKernels.HeapKernel {
        private static final long CAPACITY = 2 * Long.BYTES;
        private static final long FLAT_CARDINALITY = Long.BYTES;
        // the base of the overallocation factor pow(OVERALLOC_BASE, nDims), and the flat size past which there is none
        private static final double OVERALLOC_BASE = 1.5;
        private static final int OVERALLOC_CAP = 1024;
        final GroupByAllocator allocator;
        final int headerSize;
        final int nDims;
        final BorrowedArray result = new BorrowedArray();
        final int type;
        private final int[] accShape;
        private final int[] accStrides;
        private final BorrowedArray array = new BorrowedArray();
        private final int[] coords;
        private final int[] inputShape;
        private final int maxArrayElementCount;
        private final int[] newShape;
        private final int[] newStrides;
        private final double overallocFactor;
        private final Scratch scratch;

        ArrayElemKernel(int argumentType, int stateSize, CairoConfiguration configuration, StateHeap heap) {
            super(argumentType, argumentType, stateSize);
            this.type = argumentType;
            this.allocator = heap.allocator();
            this.maxArrayElementCount = configuration.maxArrayElementCount();
            this.nDims = ColumnType.decodeArrayDimensionality(argumentType);
            this.headerSize = Integer.BYTES * (1 + nDims);
            this.accShape = new int[nDims];
            this.accStrides = new int[nDims];
            this.coords = new int[nDims];
            this.inputShape = new int[nDims];
            this.newShape = new int[nDims];
            this.newStrides = new int[nDims];
            this.overallocFactor = Math.pow(OVERALLOC_BASE, nDims);
            this.scratch = new Scratch(allocator);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException(getClass().getSimpleName() + " appends its array results to a buffer");
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                output.appendArray(ptr == 0 ? ArrayConstant.NULL : ArrayTypeDriver.getCompactPlainValue(ptr, type, nDims, result));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), AggregateArguments.arrayAt(values, row, array));
            }
        }

        @Override
        public void clearHeap() {
            scratch.reset();
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) {
            clearHeap();
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.arrayAt(values, row, array));
            }
        }

        static void fill(long ptr, long from, long to, double value) {
            if (to > from) {
                Vect.setMemoryDouble(ptr + from * Double.BYTES, value, to - from);
            }
        }

        abstract void accumulate(long dataPtr, int accFi, double inputVal);

        void beforeAccumulate(long state) {
        }

        /**
         * A buffer of {@code newCapacity} longs or doubles with the {@code oldFlatCardinality} values of {@code oldPtr}
         * at their positions in the grown shape and zero elsewhere.
         */
        long grow(long oldPtr, int oldFlatCardinality, long newCapacity, boolean needsRemap) {
            final long newPtr = allocator.malloc(newCapacity * Long.BYTES);
            fill(newPtr, 0, newCapacity, 0);
            if (!needsRemap) {
                Unsafe.copyMemory(oldPtr, newPtr, (long) oldFlatCardinality * Long.BYTES);
            } else {
                for (int fi = 0; fi < oldFlatCardinality; fi++) {
                    ArrayView.flatIndexToCoords(fi, accStrides, coords);
                    final int newFi = ArrayView.coordsToFlatIndex(coords, newStrides);
                    Unsafe.putLong(newPtr + ((long) newFi << 3), Unsafe.getLong(oldPtr + ((long) fi << 3)));
                }
            }
            return newPtr;
        }

        void onShapeGrow(long state, int oldFlatCardinality, long newCapacity, boolean needsRemap) {
        }

        void onStart(long state, int flatCardinality, int capacity) {
        }

        long scratch(long bytes) {
            return scratch.of(bytes);
        }

        private void accumulateInput(long state, long dataPtr, ArrayView array, int[] currentAccShape) {
            beforeAccumulate(state);
            if (array.isVanilla() && innerDimsMatch(inputShape, currentAccShape)) {
                for (int i = 0, n = array.getCardinality(); i < n; i++) {
                    final double inputVal = array.getDouble(i);
                    if (Numbers.isFinite(inputVal)) {
                        accumulate(dataPtr, i, inputVal);
                    }
                }
                return;
            }
            ArrayView.computeRowMajorStrides(currentAccShape, accStrides);
            for (int d = 0; d < nDims; d++) {
                coords[d] = 0;
            }
            do {
                int inputFi = 0;
                for (int d = 0; d < nDims; d++) {
                    inputFi += coords[d] * array.getStride(d);
                }
                final double inputVal = array.getDouble(inputFi);
                if (Numbers.isFinite(inputVal)) {
                    accumulate(dataPtr, ArrayView.coordsToFlatIndex(coords, accStrides), inputVal);
                }
            } while (ArrayView.incrementCoords(coords, inputShape));
        }

        private void add(long state, ArrayView array) {
            if (array.isNull() || array.getCardinality() == 0) {
                return;
            }
            final long ptr = Unsafe.getLong(state);
            if (ptr == 0) {
                start(state, array);
                return;
            }
            readShape(ptr, accShape);
            for (int d = 0; d < nDims; d++) {
                inputShape[d] = array.getDimLen(d);
            }
            final boolean isShapeChanged = computeMaxShape();
            if (isShapeChanged) {
                growAccumulator(state, (int) Unsafe.getLong(state + FLAT_CARDINALITY));
            }
            accumulateInput(state, Unsafe.getLong(state) + headerSize, array, isShapeChanged ? newShape : accShape);
        }

        /**
         * Whether growing from {@link #accShape} to {@link #newShape} moves the values of the accumulator: some
         * dimension of more than one element changes its row-major stride. Computes {@link #accStrides} when it does.
         */
        private boolean checkNeedsRemap() {
            if (nDims <= 1) {
                return false;
            }
            ArrayView.computeRowMajorStrides(accShape, accStrides);
            for (int d = 0; d < nDims; d++) {
                if (accShape[d] > 1 && accStrides[d] != newStrides[d]) {
                    return true;
                }
            }
            return false;
        }

        private boolean computeMaxShape() {
            boolean isChanged = false;
            for (int d = 0; d < nDims; d++) {
                newShape[d] = Math.max(accShape[d], inputShape[d]);
                if (newShape[d] > ArrayView.DIM_MAX_LEN) {
                    throw CairoException.nonCritical()
                            .put("array dimension length out of range [dim=").put(d)
                            .put(", dimLen=").put(newShape[d])
                            .put(", maxLen=").put(ArrayView.DIM_MAX_LEN)
                            .put(']');
                }
                isChanged |= newShape[d] != accShape[d];
            }
            return isChanged;
        }

        private void growAccumulator(long state, int accFlatCardinality) {
            final int newFlatCardinality = ArrayView.computeRowMajorStrides(newShape, newStrides);
            if (newFlatCardinality > maxArrayElementCount) {
                throw CairoException.nonCritical()
                        .put("array element count exceeds max [max=").put(maxArrayElementCount)
                        .put(", cardinality=").put(newFlatCardinality)
                        .put(']');
            }
            final long ptr = Unsafe.getLong(state);
            final long capacity = Unsafe.getLong(state + CAPACITY);
            final boolean needsRemap = checkNeedsRemap();
            if (!needsRemap && newFlatCardinality <= capacity) {
                fill(ptr + headerSize, accFlatCardinality, newFlatCardinality, Double.NaN);
                writeHeader(ptr, newShape, newFlatCardinality);
                Unsafe.putLong(state + FLAT_CARDINALITY, newFlatCardinality);
                return;
            }
            final long newCapacity = newFlatCardinality <= OVERALLOC_CAP
                    ? Math.max(newFlatCardinality, (long) (newFlatCardinality * overallocFactor))
                    : newFlatCardinality;
            final long newPtr = allocator.malloc(headerSize + newCapacity * Double.BYTES);
            writeHeader(newPtr, newShape, newFlatCardinality);
            final long newDataPtr = newPtr + headerSize;
            if (needsRemap) {
                fill(newDataPtr, 0, newCapacity, Double.NaN);
                final long oldDataPtr = ptr + headerSize;
                for (int fi = 0; fi < accFlatCardinality; fi++) {
                    ArrayView.flatIndexToCoords(fi, accStrides, coords);
                    final int newFi = ArrayView.coordsToFlatIndex(coords, newStrides);
                    Unsafe.putDouble(newDataPtr + ((long) newFi << 3), Unsafe.getDouble(oldDataPtr + ((long) fi << 3)));
                }
            } else {
                Unsafe.copyMemory(ptr + headerSize, newDataPtr, (long) accFlatCardinality * Double.BYTES);
                fill(newDataPtr, accFlatCardinality, newCapacity, Double.NaN);
            }
            Unsafe.putLong(state, newPtr);
            Unsafe.putLong(state + FLAT_CARDINALITY, newFlatCardinality);
            Unsafe.putLong(state + CAPACITY, newCapacity);
            onShapeGrow(state, accFlatCardinality, newCapacity, needsRemap);
        }

        /**
         * Whether the dimensions past the first match, so that the row-major flat indexes of the two shapes agree.
         */
        private boolean innerDimsMatch(int[] shape1, int[] shape2) {
            for (int d = 1; d < nDims; d++) {
                if (shape1[d] != shape2[d]) {
                    return false;
                }
            }
            return true;
        }

        private void readShape(long ptr, int[] shape) {
            for (int d = 0; d < nDims; d++) {
                shape[d] = Unsafe.getInt(ptr + Integer.BYTES + ((long) d << 2));
            }
        }

        /**
         * Starts the group with its first array that is neither NULL nor empty, its values copied as they are.
         */
        private void start(long state, ArrayView array) {
            final int flatCardinality = array.getCardinality();
            final int capacity = flatCardinality <= OVERALLOC_CAP
                    ? (int) Math.min(Integer.MAX_VALUE, Math.max(flatCardinality, (long) (flatCardinality * overallocFactor)))
                    : flatCardinality;
            final long ptr = allocator.malloc(headerSize + (long) capacity * Double.BYTES);
            Unsafe.putInt(ptr, flatCardinality * Double.BYTES);
            for (int d = 0; d < nDims; d++) {
                inputShape[d] = array.getDimLen(d);
                Unsafe.putInt(ptr + Integer.BYTES + ((long) d << 2), inputShape[d]);
            }
            final long dataPtr = ptr + headerSize;
            if (array.isVanilla()) {
                for (int i = 0; i < flatCardinality; i++) {
                    Unsafe.putDouble(dataPtr + ((long) i << 3), array.getDouble(i));
                }
            } else {
                for (int d = 0; d < nDims; d++) {
                    coords[d] = 0;
                }
                int outFi = 0;
                do {
                    int inputFi = 0;
                    for (int d = 0; d < nDims; d++) {
                        inputFi += coords[d] * array.getStride(d);
                    }
                    Unsafe.putDouble(dataPtr + ((long) outFi++ << 3), array.getDouble(inputFi));
                } while (ArrayView.incrementCoords(coords, inputShape));
            }
            fill(dataPtr, flatCardinality, capacity, Double.NaN);
            Unsafe.putLong(state, ptr);
            Unsafe.putLong(state + FLAT_CARDINALITY, flatCardinality);
            Unsafe.putLong(state + CAPACITY, capacity);
            onStart(state, flatCardinality, capacity);
        }

        private void writeHeader(long ptr, int[] shape, int flatCardinality) {
            Unsafe.putInt(ptr, flatCardinality * Double.BYTES);
            for (int d = 0; d < nDims; d++) {
                Unsafe.putInt(ptr + Integer.BYTES + ((long) d << 2), shape[d]);
            }
        }
    }

    /**
     * array_elem_sum(): the Kahan sum of the finite values at each position and its compensation. A position that holds
     * no finite value, an infinite sum included, takes the next value as it is, as legacy's function does.
     */
    private static final class ArrayElemSum extends ArrayElemKernel {
        private static final long COMPENSATION = 3 * Long.BYTES;
        private long compensations;

        ArrayElemSum(int argumentType, CairoConfiguration configuration, StateHeap heap) {
            super(argumentType, 4 * Long.BYTES, configuration, heap);
        }

        @Override
        void accumulate(long dataPtr, int accFi, double inputVal) {
            final long addr = dataPtr + ((long) accFi << 3);
            final double accVal = Unsafe.getDouble(addr);
            if (Numbers.isFinite(accVal)) {
                final long compAddr = compensations + ((long) accFi << 3);
                final double c = Unsafe.getDouble(compAddr);
                final double y = inputVal - c;
                final double t = accVal + y;
                Unsafe.putDouble(compAddr, (t - accVal) - y);
                Unsafe.putDouble(addr, t);
            } else {
                Unsafe.putDouble(addr, inputVal);
            }
        }

        @Override
        void beforeAccumulate(long state) {
            compensations = Unsafe.getLong(state + COMPENSATION);
        }

        @Override
        void onShapeGrow(long state, int oldFlatCardinality, long newCapacity, boolean needsRemap) {
            Unsafe.putLong(state + COMPENSATION, grow(Unsafe.getLong(state + COMPENSATION), oldFlatCardinality, newCapacity, needsRemap));
        }

        @Override
        void onStart(long state, int flatCardinality, int capacity) {
            final long compPtr = allocator.malloc((long) capacity * Double.BYTES);
            fill(compPtr, 0, capacity, 0);
            Unsafe.putLong(state + COMPENSATION, compPtr);
        }
    }

    /**
     * isOrdered() of an IPv4: whether the values of the group never decrease as unsigned numbers, NULL the smallest.
     */
    private static final class IsOrderedIPv4 extends IsOrderedKernel {
        IsOrderedIPv4() {
            super(ColumnType.IPv4, Integer.BYTES);
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(stateOf(states, row, offset), Numbers.ipv4ToLong(Unsafe.getInt(values + ((long) row << 2))));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), Numbers.ipv4ToLong(Unsafe.getInt(values + ((long) row << 2))));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Numbers.ipv4ToLong(Unsafe.getInt(values + ((long) row << 2))));
            }
        }
    }

    /**
     * isOrdered(): a flag, set while the values of the group never decrease, and the last value, legacy's map value;
     * a group that no row reached is ordered. The value of a row is read while the flag is set, in input order, so the
     * family runs on one driver.
     */
    private abstract static class IsOrderedKernel implements AggregateKernel {
        private final int argumentType;
        private final int valueSize;

        IsOrderedKernel(int argumentType, int valueSize) {
            this.argumentType = argumentType;
            this.valueSize = valueSize;
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("isOrdered() reads its argument");
        }

        @Override
        public int argumentType() {
            return argumentType;
        }

        @Override
        public void empty(long state) {
            Unsafe.putByte(state, (byte) 1);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                Unsafe.putByte(output + i, Unsafe.getByte(stateOf(states, i, offset)));
            }
        }

        @Override
        public boolean isDemanded(long state, long values, int row) {
            return state == 0 || Unsafe.getByte(state) != 0;
        }

        @Override
        public int mapValueSize() {
            return Byte.BYTES + valueSize;
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            throw new UnsupportedOperationException("isOrdered() merges no partial states");
        }

        @Override
        public int resultType() {
            return ColumnType.BOOLEAN;
        }

        @Override
        public int stateSize() {
            return 2 * Long.BYTES;
        }

        static void add(long state, long value) {
            if (Unsafe.getByte(state) != 0) {
                if (value < Unsafe.getLong(state + Long.BYTES)) {
                    Unsafe.putByte(state, (byte) 0);
                } else {
                    Unsafe.putLong(state + Long.BYTES, value);
                }
            }
        }

        static void start(long state, long value) {
            Unsafe.putByte(state, (byte) 1);
            Unsafe.putLong(state + Long.BYTES, value);
        }
    }

    /**
     * isOrdered() of a LONG, NULL the smallest value, see {@link IsOrderedKernel}.
     */
    private static final class IsOrderedLong extends IsOrderedKernel {
        IsOrderedLong() {
            super(ColumnType.LONG, Long.BYTES);
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(stateOf(states, row, offset), Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(values + ((long) row << 3)));
            }
        }
    }

    /**
     * A kernel that keeps the values of a group with the tokens of their rows in a buffer of entries of the heap, whose
     * address the record holds, zero for a group without values. Partial states merge by appending the source's entries
     * to the destination's, or by the destination taking the source's buffer, and a group's entries sort by token when
     * it finishes, see {@link AggregateSequenceKernels}.
     */
    private abstract static class OrderedKernel extends AggregateSetKernels.HeapKernel {
        final GroupByAllocator allocator;
        private final int stride;

        OrderedKernel(int argumentType, int resultType, int stride, StateHeap heap) {
            super(argumentType, resultType, Long.BYTES);
            this.stride = stride;
            this.allocator = heap.allocator();
        }

        static long count(long ptr) {
            return ptr == 0 ? 0 : Unsafe.getLong(ptr);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException(getClass().getSimpleName() + " appends its results to a buffer");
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
                final long sourceCount = Unsafe.getLong(sourcePtr);
                final long destinationCount = Unsafe.getLong(destinationPtr);
                checkCount(destinationCount + sourceCount);
                final long ptr = reserve(destinationPtr, sourceCount);
                Vect.memcpy(entry(ptr, destinationCount), sourcePtr + ENTRIES_HEADER, sourceCount * stride);
                Unsafe.putLong(ptr, destinationCount + sourceCount);
                Unsafe.putLong(destination, ptr);
            }
        }

        @Override
        public boolean readsOrder() {
            return true;
        }

        /**
         * Fails the group whose values would number {@code count}, as legacy's function does past its size limit.
         */
        abstract void checkCount(long count);

        long entry(long ptr, long index) {
            return ptr + ENTRIES_HEADER + index * stride;
        }

        /**
         * The buffer at {@code ptr}, or a new one when it is 0, grown to hold {@code n} more entries.
         */
        long reserve(long ptr, long n) {
            if (ptr == 0) {
                final long capacity = Math.max(ENTRIES_INITIAL_CAPACITY, Numbers.ceilPow2(n));
                final long allocated = allocator.malloc(ENTRIES_HEADER + capacity * stride);
                Unsafe.putLong(allocated, 0);
                Unsafe.putLong(allocated + Long.BYTES, capacity);
                return allocated;
            }
            final long count = Unsafe.getLong(ptr);
            final long capacity = Unsafe.getLong(ptr + Long.BYTES);
            if (count + n <= capacity) {
                return ptr;
            }
            final long newCapacity = Math.max(capacity << 1, Numbers.ceilPow2(count + n));
            final long grown = allocator.realloc(ptr, ENTRIES_HEADER + capacity * stride, ENTRIES_HEADER + newCapacity * stride);
            Unsafe.putLong(grown + Long.BYTES, newCapacity);
            return grown;
        }

        /**
         * Sorts the entries of the buffer at {@code ptr} by token, stably, and returns the address of the first: a
         * natural merge sort, which merges the ascending runs of the entries in pairs until one run is left, and only
         * checks entries already in order.
         */
        long sorted(long ptr) {
            final long count = Unsafe.getLong(ptr);
            final long entries = ptr + ENTRIES_HEADER;
            if (runEnd(entries, 0, count) == count) {
                return entries;
            }
            final long bytes = count * stride;
            final long aux = allocator.malloc(bytes);
            long source = entries;
            long target = aux;
            long runs;
            do {
                runs = 0;
                for (long lo = 0; lo < count; runs++) {
                    final long mid = runEnd(source, lo, count);
                    final long hi = mid < count ? runEnd(source, mid, count) : count;
                    mergeRuns(source, target, lo, mid, hi);
                    lo = hi;
                }
                final long swap = source;
                source = target;
                target = swap;
            } while (runs > 1);
            if (source != entries) {
                Vect.memcpy(entries, source, bytes);
            }
            allocator.free(aux, bytes);
            return entries;
        }

        /**
         * Merges the runs {@code [lo, mid)} and {@code [mid, hi)} of {@code source} into {@code target}, the entries
         * of the first run first on equal tokens; the second run may be empty.
         */
        private void mergeRuns(long source, long target, long lo, long mid, long hi) {
            long left = lo;
            long right = mid;
            long out = target + lo * stride;
            while (left < mid && right < hi) {
                final long leftEntry = source + left * stride;
                final long rightEntry = source + right * stride;
                if (Unsafe.getLong(rightEntry) < Unsafe.getLong(leftEntry)) {
                    Vect.memcpy(out, rightEntry, stride);
                    right++;
                } else {
                    Vect.memcpy(out, leftEntry, stride);
                    left++;
                }
                out += stride;
            }
            if (left < mid) {
                Vect.memcpy(out, source + left * stride, (mid - left) * stride);
            } else if (right < hi) {
                Vect.memcpy(out, source + right * stride, (hi - right) * stride);
            }
        }

        /**
         * The end of the ascending run of the entries at {@code entries} that starts at entry {@code lo}.
         */
        private long runEnd(long entries, long lo, long count) {
            long i = lo + 1;
            while (i < count && Unsafe.getLong(entries + i * stride) >= Unsafe.getLong(entries + (i - 1) * stride)) {
                i++;
            }
            return i;
        }
    }

    /**
     * A buffer of the heap that a kernel reuses for each result it builds, at least as large as the largest so far,
     * which the heap frees with the aggregation.
     */
    private static final class Scratch {
        private final GroupByAllocator allocator;
        private long ptr;
        private long size;

        Scratch(GroupByAllocator allocator) {
            this.allocator = allocator;
        }

        long of(long bytes) {
            if (bytes > size) {
                ptr = size == 0 ? allocator.malloc(bytes) : allocator.realloc(ptr, size, bytes);
                size = bytes;
            }
            return ptr;
        }

        /**
         * Forgets the buffer of a heap that an execution reopened.
         */
        void reset() {
            ptr = 0;
            size = 0;
        }
    }

    /**
     * The one-dimensional DOUBLE array of a group's result, in a buffer of the heap that the kernel reuses for each
     * group: its length, padded to a long, then its values.
     */
    static final class ResultArray {
        static final int TYPE = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        private final Scratch buffer;
        private final BorrowedArray view = new BorrowedArray();
        private int length;
        private long ptr;

        ResultArray(GroupByAllocator allocator) {
            this.buffer = new Scratch(allocator);
        }

        /**
         * Forgets the buffer of a heap that an execution reopened.
         */
        void reset() {
            buffer.reset();
        }

        /**
         * The address of the {@code length} values of the next result.
         */
        long values(int length) {
            ptr = buffer.of(Long.BYTES + (long) length * Double.BYTES);
            this.length = length;
            Unsafe.putInt(ptr, length);
            return ptr + Long.BYTES;
        }

        ArrayView view() {
            return view.of(TYPE, ptr, ptr + Long.BYTES, length * Double.BYTES);
        }
    }

    /**
     * sparkline(): the group's values other than NaN with the tokens of their rows, rendered, in token order, as a
     * VARCHAR of one bar character per value, or per bucket of values when {@code width} is smaller than their count,
     * between the bounds, which default to the extremes of the values. A group past the configured size fails as it
     * grows, and a result that legacy's function cannot render, over inverted bounds or a width below 1, is an error of
     * its cell.
     */
    private static final class Sparkline extends OrderedKernel {
        private static final char[] CHARS = SparklineGroupByFunction.SPARK_CHARS;
        private final boolean hasWidth;
        private final double max;
        private final int maxValues;
        private final double min;
        private final int position;
        private final Scratch scratch;
        private final DirectUtf8String text = new DirectUtf8String();
        private final int width;
        private final int widthPosition;

        Sparkline(double min, double max, boolean hasWidth, int width, int position, int widthPosition, int maxValues, StateHeap heap) {
            super(ColumnType.DOUBLE, ColumnType.VARCHAR, VALUE_STRIDE, heap);
            this.min = min;
            this.max = max;
            this.hasWidth = hasWidth;
            this.width = width;
            this.position = position;
            this.widthPosition = widthPosition;
            this.maxValues = maxValues;
            this.scratch = new Scratch(allocator);
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                if (ptr == 0) {
                    output.appendVarchar(null);
                    continue;
                }
                try {
                    output.appendVarchar(render(sorted(ptr), (int) count(ptr)));
                } catch (CairoException e) {
                    output.appendFailedValue(i, e);
                }
            }
        }

        @Override
        public int mapValueSize() {
            // the buffer's address, count and capacity, the descriptor buffer's address, count and capacity, and the
            // last frame
            return 7 * Long.BYTES;
        }

        @Override
        public void clearHeap() {
            scratch.reset();
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) {
            clearHeap();
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            final long doubles = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), Unsafe.getLong(tokens + ((long) row << 3)), Unsafe.getDouble(doubles + ((long) row << 3)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            final long doubles = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(tokens + ((long) row << 3)), Unsafe.getDouble(doubles + ((long) row << 3)));
            }
        }

        @Override
        void checkCount(long count) {
            if (count > maxValues) {
                throw CairoException.nonCritical().position(position).put("sparkline() result exceeds max size of ").put((long) maxValues * 3).put(" bytes");
            }
        }

        private void add(long state, long token, double value) {
            if (Double.isNaN(value)) {
                return;
            }
            final long ptr = Unsafe.getLong(state);
            final long count = count(ptr);
            // legacy's function checks the size from the group's second value on
            if (count > 0) {
                checkCount(count + 1);
            }
            final long target = reserve(ptr, 1);
            final long entry = entry(target, count);
            Unsafe.putLong(entry, token);
            Unsafe.putDouble(entry + Long.BYTES, value);
            Unsafe.putLong(target, count + 1);
            Unsafe.putLong(state, target);
        }

        private char charForValue(double value, double min, double range) {
            if (range == 0.0) {
                return CHARS[CHARS.length - 1];
            }
            final double clamped = Math.max(min, Math.min(min + range, value));
            final int index = (int) ((clamped - min) / range * (CHARS.length - 1));
            return CHARS[Math.min(index, CHARS.length - 1)];
        }

        /**
         * Writes the three UTF-8 bytes of {@code c}, a character of the Basic Multilingual Plane, as character
         * {@code index} of the text at {@code out}, with a fourth byte past them, which the next character overwrites.
         */
        private void putChar(long out, int index, char c) {
            final int packed = (0xE0 | ((c >> 12) & 0x0F))
                    | ((0x80 | ((c >> 6) & 0x3F)) << 8)
                    | ((0x80 | (c & 0x3F)) << 16);
            Unsafe.putInt(out + index * 3L, packed);
        }

        private Utf8Sequence render(long entries, int size) {
            if (!Double.isNaN(min) && !Double.isNaN(max) && min > max) {
                throw CairoException.nonCritical().position(position).put("sparkline() min must not exceed max [min=").put(min).put(", max=").put(max).put(']');
            }
            double lo = min;
            double hi = max;
            if (Double.isNaN(min) || Double.isNaN(max)) {
                double valueMin = Unsafe.getDouble(entries + Long.BYTES);
                double valueMax = valueMin;
                for (int i = 1; i < size; i++) {
                    final double v = Unsafe.getDouble(entries + (long) i * VALUE_STRIDE + Long.BYTES);
                    if (v < valueMin) {
                        valueMin = v;
                    }
                    if (v > valueMax) {
                        valueMax = v;
                    }
                }
                lo = Double.isNaN(min) ? valueMin : min;
                hi = Double.isNaN(max) ? valueMax : max;
            }
            final int effectiveWidth;
            if (hasWidth) {
                if (width < 1) {
                    throw CairoException.nonCritical().position(widthPosition).put("width must be a positive integer");
                }
                effectiveWidth = width;
            } else {
                effectiveWidth = size;
            }
            final int outChars = Math.min(effectiveWidth, size);
            // the groups grow to the size limit at most
            assert outChars <= maxValues;
            final long outBytes = (long) outChars * 3;
            final long out = scratch.of(outBytes + 1);
            final double range = hi - lo;
            if (effectiveWidth >= size) {
                for (int i = 0; i < size; i++) {
                    putChar(out, i, charForValue(Unsafe.getDouble(entries + (long) i * VALUE_STRIDE + Long.BYTES), lo, range));
                }
            } else {
                final double bucketSize = (double) size / effectiveWidth;
                for (int i = 0; i < effectiveWidth; i++) {
                    final int from = (int) (i * bucketSize);
                    final int to = (int) ((i + 1) * bucketSize);
                    double sum = 0;
                    for (int j = from; j < to; j++) {
                        sum += Unsafe.getDouble(entries + (long) j * VALUE_STRIDE + Long.BYTES);
                    }
                    putChar(out, i, charForValue(sum / (to - from), lo, range));
                }
            }
            return text.of(out, out + outBytes);
        }
    }

    /**
     * string_agg() of a STRING: the address of the group's text, zero before a value other than NULL reached the group,
     * and, for all the groups of the aggregation, the bytes their texts took, which fail the aggregation past the
     * configured limit at the position of the argument, as legacy's function counts them. Legacy's map value holds the
     * index of a sink of its own and a flag.
     */
    private static final class StringAggString extends AggregateSetKernels.TextResultKernel {
        private final char delimiter;
        private final int maxBytes;
        private final int position;
        private final GroupByCharSink sink = new GroupByCharSink();
        private final DirectString value = new DirectString();
        private long touchedBytes;

        StringAggString(char delimiter, int position, int maxBytes, StateHeap heap) {
            super(ColumnType.STRING, ColumnType.STRING, Long.BYTES);
            this.delimiter = delimiter;
            this.position = position;
            this.maxBytes = maxBytes;
            sink.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                output.appendStr(ptr == 0 ? null : sink.of(ptr));
            }
        }

        @Override
        public int mapValueSize() {
            return Integer.BYTES + Byte.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), AggregateArguments.stringAt(values, row, value));
            }
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) {
            touchedBytes = 0;
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.stringAt(values, row, value));
            }
        }

        private void add(long state, @Nullable CharSequence value) {
            if (value == null) {
                return;
            }
            final long ptr = Unsafe.getLong(state);
            sink.of(ptr);
            final int length = sink.length();
            if (ptr != 0) {
                sink.putAscii(delimiter);
            }
            sink.put(value);
            Unsafe.putLong(state, sink.ptr());
            touchedBytes += (long) (sink.length() - length) * Character.BYTES;
            if (touchedBytes > maxBytes) {
                throw CairoException.nonCritical().position(position).put("string_agg() result exceeds max size of ").put(maxBytes).put(" bytes");
            }
        }
    }

    /**
     * string_agg() of a VARCHAR: the address of the group's text, zero before a value other than NULL reached the group.
     * The delimiter joins the text as legacy's sink writes it, as its low byte, which flags the text non-ASCII.
     */
    private static final class StringAggVarchar extends AggregateSetKernels.TextResultKernel {
        private final char delimiter;
        private final GroupByUtf8Sink sink = new GroupByUtf8Sink();
        private final Utf8SplitString value = new Utf8SplitString();

        StringAggVarchar(char delimiter, StateHeap heap) {
            super(ColumnType.VARCHAR, ColumnType.VARCHAR, Long.BYTES);
            this.delimiter = delimiter;
            sink.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                output.appendVarchar(ptr == 0 ? null : sink.of(ptr));
            }
        }

        @Override
        public int mapValueSize() {
            return Integer.BYTES + Byte.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), AggregateArguments.varcharAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.varcharAt(values, row, value));
            }
        }

        private void add(long state, @Nullable Utf8Sequence value) {
            if (value == null) {
                return;
            }
            final long ptr = Unsafe.getLong(state);
            sink.of(ptr);
            if (ptr != 0) {
                sink.putAscii(delimiter);
            }
            sink.put(value);
            Unsafe.putLong(state, sink.headerPtr());
        }
    }

    /**
     * twap() of a DOUBLE price over a TIMESTAMP: the group's observations whose price is not NaN and whose timestamp is
     * not NULL, with the tokens of their rows, finished, in token order, to the area under the step function of the
     * prices over the time they cover, divided by that time, or to the mean of the prices when they share one
     * timestamp, as legacy's function computes it; NULL without observations.
     */
    private static final class Twap extends OrderedKernel {
        private final int timestampType;

        Twap(int timestampType, StateHeap heap) {
            super(ColumnType.DOUBLE, ColumnType.DOUBLE, TWAP_STRIDE, heap);
            this.timestampType = timestampType;
        }

        @Override
        public int argumentCount() {
            return 2;
        }

        @Override
        public int argumentType(int index) {
            return index == 0 ? ColumnType.DOUBLE : timestampType;
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(stateOf(states, i, offset));
                Unsafe.putDouble(output + ((long) i << 3), ptr == 0 ? Double.NaN : twap(sorted(ptr), count(ptr)));
            }
        }

        @Override
        public int mapValueSize() {
            return 7 * Long.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            final long prices = Unsafe.getLong(values);
            final long timestamps = Unsafe.getLong(values + Long.BYTES);
            final long tokens = Unsafe.getLong(values + 2 * Long.BYTES);
            for (int row = 0; row < count; row++) {
                final long shift = (long) row << 3;
                add(stateOf(states, row, offset), Unsafe.getLong(tokens + shift), Unsafe.getLong(timestamps + shift), Unsafe.getDouble(prices + shift));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            final long prices = Unsafe.getLong(values);
            final long timestamps = Unsafe.getLong(values + Long.BYTES);
            final long tokens = Unsafe.getLong(values + 2 * Long.BYTES);
            for (int row = lo; row < hi; row++) {
                final long shift = (long) row << 3;
                add(state, Unsafe.getLong(tokens + shift), Unsafe.getLong(timestamps + shift), Unsafe.getDouble(prices + shift));
            }
        }

        @Override
        void checkCount(long count) {
        }

        private static double twap(long entries, long count) {
            if (count == 1) {
                return Unsafe.getDouble(entries + 2 * Long.BYTES);
            }
            double weightedSum = 0;
            final long firstTs = Unsafe.getLong(entries + Long.BYTES);
            long prevTs = firstTs;
            double prevPrice = Unsafe.getDouble(entries + 2 * Long.BYTES);
            double priceSum = prevPrice;
            for (long i = 1; i < count; i++) {
                final long entry = entries + i * TWAP_STRIDE;
                final long currTs = Unsafe.getLong(entry + Long.BYTES);
                final double currPrice = Unsafe.getDouble(entry + 2 * Long.BYTES);
                weightedSum += prevPrice * (currTs - prevTs);
                priceSum += currPrice;
                prevTs = currTs;
                prevPrice = currPrice;
            }
            final long totalDuration = prevTs - firstTs;
            return totalDuration > 0 ? weightedSum / totalDuration : priceSum / count;
        }

        private void add(long state, long token, long timestamp, double price) {
            if (Double.isNaN(price) || timestamp == Numbers.LONG_NULL) {
                return;
            }
            final long ptr = Unsafe.getLong(state);
            final long count = count(ptr);
            final long target = reserve(ptr, 1);
            final long entry = entry(target, count);
            Unsafe.putLong(entry, token);
            Unsafe.putLong(entry + Long.BYTES, timestamp);
            Unsafe.putDouble(entry + 2 * Long.BYTES, price);
            Unsafe.putLong(target, count + 1);
            Unsafe.putLong(state, target);
        }
    }
}
