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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.window.AbstractWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.CadenceFunctionFactory;
import io.questdb.griffin.engine.functions.window.SwingingDoor;
import io.questdb.griffin.engine.functions.window.UniformFunctionFactory;
import io.questdb.griffin.engine.table.LttbAlgorithm;
import io.questdb.griffin.engine.table.SubsampleAlgorithm;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The keep flags of SUBSAMPLE, a BOOLEAN per row of the window's partition in its order, as legacy's functions mark
 * them; each reads the whole partition, which its run holds:
 * <ul>
 *     <li>m4(), minmax() and lttb(): the (timestamp, value) points of the rows that are not NULL, which the algorithm of
 *     the family selects down to the target count;</li>
 *     <li>uniform() and cadence(): rows by their ordinal, evenly spaced or at a stride from an offset;</li>
 *     <li>sdt(): the points the swinging door keeps, partition by partition.</li>
 * </ul>
 * A target, a stride or a seed is a constant or a bind variable, which the kernel reads and validates as an execution
 * opens it, as legacy's function does. A SUBSAMPLE call, see {@code WindowSpec#isSubsampleKeepFlag}, fails over more
 * rows than the configured maximum, as legacy's does.
 */
final class WindowSubsampleKernels {
    private static final int CIRCUIT_BREAKER_CHECK_MASK = 1023;

    private WindowSubsampleKernels() {
    }

    private static int ordinal(WindowKernel.Run run, int position) {
        return Unsafe.getInt(run.ordinals + ((long) position << 2));
    }

    /**
     * Writes the keep flag of the row at position {@code position} of {@code run}.
     */
    private static void putFlag(WindowKernel.Run run, int position, boolean isKept) {
        Unsafe.putByte(run.results + ordinal(run, position), (byte) (isKept ? 1 : 0));
    }

    /**
     * m4(), minmax() and lttb() over the (timestamp, value) points of the partition's rows: a row whose timestamp or
     * value is NULL, a DOUBLE that is not finite being NULL, is dropped; the timestamps ascend, or the call fails; the
     * points the algorithm of the family selects, all of them when they are no more than the target, are kept. The
     * values are LONG for an integral argument and DOUBLE otherwise, as the algorithm compares them.
     */
    static final class BucketSelect extends Subsample {
        private final SubsampleAlgorithm algorithm;
        private final boolean isIntegral;
        private final String name;
        // the selected points of a run, ascending, which grows by doubling
        private final DirectLongList selection = new DirectLongList(64, MemoryTag.NATIVE_DEFAULT, true);
        private final Function targetFunction;
        private final int targetPosition;
        private long target;

        BucketSelect(String name, SubsampleAlgorithm algorithm, boolean isIntegral, Function targetFunction, int targetPosition, long maxRows,
                     int position) {
            super(maxRows, position);
            this.name = name;
            this.algorithm = algorithm;
            this.isIntegral = isIntegral;
            this.targetFunction = targetFunction;
            this.targetPosition = targetPosition;
        }

        @Override
        public void close() {
            release();
            Misc.free(targetFunction);
        }

        @Override
        public void evaluate(Run run) {
            assert run.values != 0 && run.secondValues != 0 : "the timestamps and the values of a series";
            checkRowCount(run);
            // the points of the rows that are not NULL, in the run's order, in the run's own part of the scratch
            final long points = run.scratch + ((long) run.lo << 4);
            int count = 0;
            long previous = 0;
            for (int p = run.lo; p < run.hi; p++) {
                final int ordinal = ordinal(run, p);
                final long timestamp = Unsafe.getLong(run.values + ((long) ordinal << 3));
                final long value = Unsafe.getLong(run.secondValues + ((long) ordinal << 3));
                if (isNull(timestamp, value)) {
                    continue;
                }
                if (count > 0 && timestamp < previous) {
                    throw CairoException.nonCritical().position(position).put(name).put("() requires the timestamp argument in ascending ORDER BY order");
                }
                previous = timestamp;
                final long point = points + ((long) count++ << 4);
                Unsafe.putLong(point, timestamp);
                Unsafe.putLong(point + Long.BYTES, value);
            }
            final boolean isEveryPoint = count <= target;
            if (!isEveryPoint) {
                algorithm.select(points, count, (int) target, isIntegral, selection, run.circuitBreaker);
            }
            int point = 0;
            int selected = 0;
            for (int p = run.lo; p < run.hi; p++) {
                final int ordinal = ordinal(run, p);
                if (isNull(Unsafe.getLong(run.values + ((long) ordinal << 3)), Unsafe.getLong(run.secondValues + ((long) ordinal << 3)))) {
                    putFlag(run, p, false);
                    continue;
                }
                final boolean isKept = isEveryPoint || selected < selection.size() && selection.get(selected) == point;
                if (isKept && !isEveryPoint) {
                    selected++;
                }
                point++;
                putFlag(run, p, isKept);
            }
        }

        @Override
        public void open(SqlExecutionContext executionContext) throws SqlException {
            target = AbstractWindowFunctionFactory.validateTarget(read(targetFunction, executionContext), targetPosition);
            selection.setMemoryTracker(executionContext.getMemoryTracker());
            selection.reopen();
            if (algorithm instanceof LttbAlgorithm lttb) {
                lttb.setMemoryTracker(executionContext.getMemoryTracker());
            }
        }

        @Override
        public void release() {
            selection.close();
            if (algorithm instanceof LttbAlgorithm lttb) {
                lttb.close();
            }
        }

        @Override
        public int scratchSize() {
            return SubsampleAlgorithm.ENTRY_SIZE;
        }

        private boolean isNull(long timestamp, long value) {
            return timestamp == Numbers.LONG_NULL || (isIntegral ? value == Numbers.LONG_NULL : Numbers.isNull(Double.longBitsToDouble(value)));
        }
    }

    /**
     * cadence(stride) and cadence(stride, seed): the first row, every stride-th row from the stride plus the offset on,
     * and the last row once the stride is no more than the rows; a stride of 1 keeps every row.
     */
    static final class Cadence extends Subsample {
        // no seed, offset 0; a literal NULL, an offset of the execution's random sequence; otherwise a mix of the seed
        private final @Nullable Function seedFunction;
        private final int seedPosition;
        private final Function strideFunction;
        private final int stridePosition;
        // the offset a literal NULL seed drew from the execution's random sequence, -1 before the first open
        private long drawnOffset = -1;
        private long offset;
        private long stride;

        Cadence(Function strideFunction, int stridePosition, @Nullable Function seedFunction, int seedPosition, long maxRows, int position) {
            super(maxRows, position);
            this.strideFunction = strideFunction;
            this.stridePosition = stridePosition;
            this.seedFunction = seedFunction;
            this.seedPosition = seedPosition;
        }

        @Override
        public void close() {
            Misc.free(strideFunction);
            Misc.free(seedFunction);
        }

        @Override
        public void evaluate(Run run) {
            checkRowCount(run);
            final int count = run.hi - run.lo;
            for (int p = run.lo; p < run.hi; p++) {
                putFlag(run, p, stride == 1);
            }
            if (stride == 1 || count == 0) {
                return;
            }
            putFlag(run, run.lo, true);
            if (stride > count) {
                return;
            }
            for (long position = stride + offset, i = 1; position < count; position += stride, i++) {
                if ((i & CIRCUIT_BREAKER_CHECK_MASK) == 0) {
                    run.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                putFlag(run, (int) (run.lo + position), true);
            }
            putFlag(run, run.hi - 1, true);
        }

        @Override
        public void open(SqlExecutionContext executionContext) throws SqlException {
            stride = AbstractWindowFunctionFactory.validateStride(read(strideFunction, executionContext), stridePosition);
            offset = 0;
            if (seedFunction != null && stride > 1) {
                if (seedFunction.isNullConstant()) {
                    // drawn once: an execution that starts its rows again keeps them, as legacy's cursor does
                    if (drawnOffset < 0) {
                        drawnOffset = executionContext.getRandom().nextInt((int) stride);
                    }
                    offset = drawnOffset;
                } else {
                    final long seed = read(seedFunction, executionContext);
                    if (seed == Numbers.LONG_NULL) {
                        throw SqlException.$(seedPosition, "seed must be set");
                    }
                    offset = CadenceFunctionFactory.deterministicOffset(seed, stride);
                }
            }
        }
    }

    /**
     * sdt(): the points of the partition's rows that the swinging door of the deviation keeps, fed in the partition's
     * order, each row's flag set as it comes and cleared when a later point makes it interior; a row whose timestamp or
     * value is NULL follows the call's NULLS: kept, ending the series, or with IGNORE NULLS dropped.
     */
    static final class Sdt extends Subsample implements SwingingDoor.Sink {
        private final double deviation;
        private final SwingingDoor door = new SwingingDoor();
        private final boolean isIgnoringNulls;
        private Run run;

        Sdt(double deviation, boolean isIgnoringNulls) {
            super(Long.MAX_VALUE, 0);
            this.deviation = deviation;
            this.isIgnoringNulls = isIgnoringNulls;
        }

        @Override
        public void evaluate(Run run) {
            assert run.values != 0 && run.secondValues != 0 : "the timestamps and the values of a series";
            this.run = run;
            door.reset();
            door.configure(deviation);
            for (int p = run.lo; p < run.hi; p++) {
                final int ordinal = ordinal(run, p);
                final long timestamp = Unsafe.getLong(run.values + ((long) ordinal << 3));
                final double value = Unsafe.getDouble(run.secondValues + ((long) ordinal << 3));
                door.accept(p - run.lo, timestamp, value, Numbers.isNull(value) || timestamp == Numbers.LONG_NULL, isIgnoringNulls, this);
            }
            this.run = null;
        }

        @Override
        public void mark(long index, boolean keep) {
            putFlag(run, (int) (run.lo + index), keep);
        }
    }

    /**
     * uniform(): every row of no more than the target rows, otherwise the target rows spaced evenly from the first to
     * the last.
     */
    static final class Uniform extends Subsample {
        private final Function targetFunction;
        private final int targetPosition;
        private long target;

        Uniform(Function targetFunction, int targetPosition, long maxRows, int position) {
            super(maxRows, position);
            this.targetFunction = targetFunction;
            this.targetPosition = targetPosition;
        }

        @Override
        public void close() {
            Misc.free(targetFunction);
        }

        @Override
        public void evaluate(Run run) {
            checkRowCount(run);
            final long count = run.hi - run.lo;
            final boolean isEveryRow = count <= target;
            for (int p = run.lo; p < run.hi; p++) {
                putFlag(run, p, isEveryRow);
            }
            if (isEveryRow) {
                return;
            }
            for (long i = 0; i < target; i++) {
                if ((i & CIRCUIT_BREAKER_CHECK_MASK) == 0) {
                    run.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                putFlag(run, (int) (run.lo + UniformFunctionFactory.position(i, count, target)), true);
            }
        }

        @Override
        public void open(SqlExecutionContext executionContext) throws SqlException {
            target = AbstractWindowFunctionFactory.validateTarget(read(targetFunction, executionContext), targetPosition);
        }
    }

    /**
     * A keep flag of SUBSAMPLE, which evaluates the runs of a materialized window.
     */
    private abstract static class Subsample implements WindowKernel {
        // the rows a SUBSAMPLE call reads at most, Long.MAX_VALUE for a direct call
        final long maxRows;
        final int position;

        Subsample(long maxRows, int position) {
            this.maxRows = maxRows;
            this.position = position;
        }

        @Override
        public void initialize(long state) {
            throw new AssertionError("a keep flag keeps no streaming state");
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
        public int stateSize() {
            return 0;
        }

        @Override
        public int stream(Batch batch, long output) {
            throw new AssertionError("a keep flag reads the whole partition");
        }

        /**
         * The value of {@code parameter}, a constant or a bind variable, for the execution of {@code executionContext}.
         */
        static long read(Function parameter, SqlExecutionContext executionContext) throws SqlException {
            parameter.init(null, executionContext);
            return parameter.getLong(null);
        }

        /**
         * Fails a SUBSAMPLE call over a partition of more rows than the configured maximum.
         */
        void checkRowCount(Run run) {
            if (run.hi - run.lo > maxRows) {
                throw CairoException.nonCritical().position(position).put("SUBSAMPLE input exceeds maximum of ").put(maxRows).put(" rows (raise ")
                        .put(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS.getPropertyPath()).put(')');
            }
        }
    }
}
