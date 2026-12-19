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

import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.InterpolationUtil;
import io.questdb.std.BitSet;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The values of the groups a SAMPLE BY aggregate emits, row by row, for a FILL(LINEAR) that interpolates aggregates
 * through more than their results: the fill reads a group's value back as data, interpolates the values of two rows at
 * the boundaries of a gap, and the value of a bucket in the gap. The aggregate keeps the values of its legacy functions
 * ({@link OfFunctions}) or the states of its kernels ({@link OfKernels}); the fill frees the rows chunk by chunk as it
 * consumes them.
 */
abstract class BatchInterpolation implements QuietCloseable {
    final int firstColumn;
    // two values a gap writes, after the address of one value a kernel finishes
    final DirectLongList scratch = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    final BatchRows.FixedWidthState states;
    // the bytes of one row's value, in longs
    final long stride;

    private static SqlException unsupportedFunction(String functionName) {
        return SqlException.position(0).put("interpolation is not supported for function: ").put(functionName);
    }

    /**
     * {@code firstColumn}: the output column of the first aggregate; {@code valueSize}: the bytes of a group's value.
     */
    BatchInterpolation(int firstColumn, long valueSize) {
        this.firstColumn = firstColumn;
        this.stride = (valueSize + Long.BYTES - 1) / Long.BYTES;
        this.states = new BatchRows.FixedWidthState(stride);
    }

    /**
     * Appends the value of the group of {@code group}, the next row.
     */
    abstract void append(Record group);

    /**
     * Interpolates, for each aggregate the fill interpolates through its value, the values of rows {@code row} and
     * {@code next}, of one key, around a gap that ends at {@code end} and starts at {@code start}.
     */
    abstract void boundary(long row, long next, long end, long start);

    @Override
    public void close() {
        states.close();
        scratch.close();
    }

    /**
     * Appends the result of aggregate column {@code column} of row {@code row} to {@code buffer}.
     */
    abstract void data(ColumnBuffer buffer, int column, long row);

    /**
     * Appends to {@code buffer} the result of aggregate column {@code column} at a bucket of width {@code width} in the
     * gap between rows {@code a} and {@code b}, or NULL when {@code a} is negative; with an {@code anchorWidth}, the
     * line runs through the value at the anchor bucket of that width instead of row {@code a}.
     */
    abstract void gap(ColumnBuffer buffer, int column, long a, long b, long width, long anchorWidth);

    /**
     * Whether the fill interpolates output column {@code column} through its value.
     */
    abstract boolean handles(int column);

    void open(MemoryTracker tracker) throws SqlException {
        states.open(tracker);
        scratch.setMemoryTracker(tracker);
        scratch.setCapacity(1 + 2 * stride);
    }

    void releaseChunk(int chunkIndex) {
        states.releaseChunk(chunkIndex);
    }

    /**
     * The values of the legacy functions of an aggregate, see {@link GroupByFunction#interpolateBoundary}.
     */
    static final class OfFunctions extends BatchInterpolation {
        private final ObjList<GroupByFunction> functions;
        private final FlyweightPackedMapValue left;
        private final FlyweightPackedMapValue result;
        private final FlyweightPackedMapValue right;

        OfFunctions(int firstColumn, ObjList<GroupByFunction> functions, ColumnTypes types) {
            this(firstColumn, functions, new FlyweightPackedMapValue(types), new FlyweightPackedMapValue(types), new FlyweightPackedMapValue(types));
        }

        private OfFunctions(int firstColumn, ObjList<GroupByFunction> functions, FlyweightPackedMapValue left, FlyweightPackedMapValue right,
                            FlyweightPackedMapValue result) {
            super(firstColumn, result.getSizeInBytes());
            this.functions = functions;
            this.left = left;
            this.right = right;
            this.result = result;
        }

        @Override
        void append(Record group) {
            result.of(states.append());
            ((MapRecord) group).copyValue(result);
        }

        @Override
        void boundary(long row, long next, long end, long start) {
            left.of(states.address(row));
            right.of(states.address(next));
            for (int i = 0; i < functions.size(); i++) {
                final GroupByFunction function = functions.getQuick(i);
                if (!function.isScalar()) {
                    InterpolationUtil.interpolateBoundary(function, end, left, right, true);
                    InterpolationUtil.interpolateBoundary(function, start, left, right, false);
                }
            }
        }

        @Override
        void data(ColumnBuffer buffer, int column, long row) {
            result.of(states.address(row));
            buffer.append(functions.getQuick(column - firstColumn), result);
        }

        @Override
        void gap(ColumnBuffer buffer, int column, long a, long b, long width, long anchorWidth) {
            final GroupByFunction function = functions.getQuick(column - firstColumn);
            final long values = scratch.getAddress() + Long.BYTES;
            result.of(values);
            function.setNull(result);
            if (a >= 0) {
                left.of(states.address(a));
                right.of(states.address(b));
                if (anchorWidth > 0) {
                    InterpolationUtil.interpolateGap(function, result, anchorWidth, left, right);
                    left.of(values);
                    result.of(values + stride * Long.BYTES);
                    function.setNull(result);
                }
                InterpolationUtil.interpolateGap(function, result, width, left, right);
            }
            buffer.append(function, result);
        }

        @Override
        boolean handles(int column) {
            return column >= firstColumn && !functions.getQuick(column - firstColumn).isScalar();
        }

        @Override
        void open(MemoryTracker tracker) throws SqlException {
            for (int i = 0; i < functions.size(); i++) {
                final GroupByFunction function = functions.getQuick(i);
                if (!function.isScalar() && !function.isInterpolationSupported()) {
                    throw unsupportedFunction(function.getClass().getName());
                }
            }
            super.open(tracker);
        }
    }

    /**
     * The states of the kernels of an aggregate, of which those of {@code interpolated} interpolate their states, see
     * {@link AggregateKernel#interpolateBoundary}.
     */
    static final class OfKernels extends BatchInterpolation {
        private final BitSet interpolated;
        private final AggregateKernelSet kernels;
        private final @Nullable String unsupportedFunctionName;

        OfKernels(int firstColumn, AggregateKernelSet kernels, BitSet interpolated, @Nullable String unsupportedFunctionName) {
            super(firstColumn, kernels.getStateSize());
            this.kernels = kernels;
            this.interpolated = interpolated;
            this.unsupportedFunctionName = unsupportedFunctionName;
        }

        @Override
        void append(Record group) {
            Vect.memcpy(states.append(), kernels.stateOfGroup(group), kernels.getStateSize());
        }

        @Override
        void boundary(long row, long next, long end, long start) {
            final long left = states.address(row);
            final long right = states.address(next);
            for (int i = 0, n = kernels.size(); i < n; i++) {
                if (interpolated.get(i)) {
                    final AggregateKernel kernel = kernels.getKernel(i);
                    final long offset = kernels.getOffset(i);
                    kernel.interpolateBoundary(left + offset, right + offset, end, true);
                    kernel.interpolateBoundary(left + offset, right + offset, start, false);
                }
            }
        }

        @Override
        void data(ColumnBuffer buffer, int column, long row) {
            finish(buffer, column - firstColumn, states.address(row));
        }

        @Override
        void gap(ColumnBuffer buffer, int column, long a, long b, long width, long anchorWidth) {
            final int index = column - firstColumn;
            final AggregateKernel kernel = kernels.getKernel(index);
            final long offset = kernels.getOffset(index);
            final long values = scratch.getAddress() + Long.BYTES;
            long result = values;
            kernel.empty(result + offset);
            if (a >= 0) {
                long left = states.address(a);
                final long right = states.address(b);
                if (anchorWidth > 0) {
                    kernel.interpolateGap(result + offset, left + offset, right + offset, anchorWidth);
                    left = values;
                    result = values + stride * Long.BYTES;
                    kernel.empty(result + offset);
                }
                kernel.interpolateGap(result + offset, left + offset, right + offset, width);
            }
            finish(buffer, index, result);
        }

        @Override
        boolean handles(int column) {
            return column >= firstColumn && interpolated.get(column - firstColumn);
        }

        @Override
        void open(MemoryTracker tracker) throws SqlException {
            if (unsupportedFunctionName != null) {
                throw unsupportedFunction(unsupportedFunctionName);
            }
            super.open(tracker);
        }

        /**
         * Appends the result of kernel {@code index} of the states at {@code states} to {@code buffer}.
         */
        private void finish(ColumnBuffer buffer, int index, long states) {
            final long list = scratch.getAddress();
            Unsafe.putLong(list, states);
            kernels.getKernel(index).finish(list, kernels.getOffset(index), 1, buffer);
        }
    }
}
