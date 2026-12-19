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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ExplainNode;
import io.questdb.griffin.engine.functions.table.TableFunctionArguments;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Abstract base class for generate_series record cursor factories.
 */
public abstract class AbstractGenerateSeriesRecordCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
    protected final TableFunctionArguments arguments;
    /**
     * The end function for the series.
     */
    public final Function endFunc;
    /**
     * The start function for the series.
     */
    public final Function startFunc;
    /**
     * The step function for the series.
     */
    public final Function stepFunc;
    /**
     * The step argument position for error reporting.
     */
    int stepPosition;

    /**
     * Constructs a new generate series record cursor factory.
     *
     * @param metadata     the record metadata
     * @param startFunc    the start function
     * @param endFunc      the end function
     * @param stepFunc     the step function
     * @param argPositions the argument positions for error reporting
     * @throws SqlException if arguments are invalid
     */
    public AbstractGenerateSeriesRecordCursorFactory(RecordMetadata metadata, Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        super(metadata);

        if (!startFunc.isConstantOrRuntimeConstant() || startFunc.isNullConstant()) {
            throw SqlException.$(argPositions.getQuick(0), "start argument must be a non-null constant or bind variable constant");
        }
        if (!endFunc.isConstantOrRuntimeConstant() || endFunc.isNullConstant()) {
            throw SqlException.$(argPositions.getQuick(1), "end argument must be a non-null constant or bind variable constant");
        }
        if (!stepFunc.isConstantOrRuntimeConstant() || stepFunc.isNullConstant()) {
            assert argPositions.size() > 2;
            throw SqlException.$(argPositions.getQuick(2), "step argument must be a non-null constant or bind variable constant");
        }

        this.arguments = new TableFunctionArguments(startFunc, endFunc, stepFunc);
        this.startFunc = startFunc;
        this.endFunc = endFunc;
        this.stepFunc = stepFunc;
        this.stepPosition = argPositions.size() > 2 ? argPositions.getQuick(2) : 0;
    }

    /**
     * The series is the only column, and it follows the direction of the step, see {@link #getScanDirection()}.
     */
    @Override
    public int getOrderedColumnIndex() {
        return 0;
    }

    /**
     * The direction of a constant integral step. A bind-variable step is only known at runtime, so the order cannot be
     * guaranteed at plan time, and reading it off the unbound function would yield a misleading direction.
     */
    @Override
    public int getScanDirection() {
        if (!stepFunc.isConstant()) {
            return SCAN_DIRECTION_OTHER;
        }
        final long step = stepFunc.getLong(null);
        return step > 0 ? SCAN_DIRECTION_FORWARD : step < 0 ? SCAN_DIRECTION_BACKWARD : SCAN_DIRECTION_OTHER;
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        final ExplainNode node = new ExplainNode("Function Scan").table("generate_series")
                .detail("start", arguments.getQuick(0))
                .detail("end", arguments.getQuick(1));
        return arguments.size() > 2 ? node.detail("step", arguments.getQuick(2)) : node;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("generate_series")
                .meta("start").val(startFunc)
                .meta("end").val(endFunc)
                .meta("step").val(stepFunc);
    }

    // The factory owns its arguments, and a runtime constant one, such as a sub-query, holds native memory.
    @Override
    protected void _close() {
        CairoException.rethrowCleanupFailure(arguments.closeFunctions(null));
    }

    /**
     * Abstract base class for generate_series record cursors.
     */
    public abstract static class AbstractGenerateSeriesRecordCursor implements NoRandomAccessRecordCursor {
        protected SqlExecutionCircuitBreaker circuitBreaker;

        @Override
        public void close() {
        }

        public void of(SqlExecutionContext executionContext) {
            circuitBreaker = executionContext.getCircuitBreaker();
            toTop();
        }
    }

    /**
     * The rows start + step * i, for i from 0 below size, of a series whose step has a constant width. The record
     * cursors and the batch sources walk it alike.
     */
    static final class ArithmeticSeries {
        // Rows already handed out. The walk counts rather than comparing value with end: neither end of the series is
        // bounds-checked, so every arithmetic position, toTop()'s start - step included, can run off the end of the
        // long range, and a comparison cannot tell a wrapped value from an in-range one.
        long rowIndex;
        long size;
        long start;
        long step;
        long value;

        boolean next() {
            if (rowIndex >= size) {
                return false;
            }
            value = valueAt(rowIndex++);
            return true;
        }

        void of(long start, long end, long step, int stepPosition) throws SqlException {
            if (step == 0) {
                throw SqlException.$(stepPosition, "step cannot be zero");
            }
            of(start, end, step, step > 0);
        }

        /**
         * Swaps the ends when the step runs against them, so that they bound a range.
         */
        void of(long start, long end, long step, boolean isAscending) {
            if (start <= end && !isAscending || start >= end && isAscending) {
                final long temp = start;
                start = end;
                end = temp;
            }
            // The span between the ends can need the 64th bit, so subtract in the direction that cannot go negative
            // and divide the result as unsigned. Math.abs(step) is likewise the step's magnitude read unsigned, which
            // is what a step of Long.MIN_VALUE needs. Saturate on the +1 rather than wrapping: a count no long can
            // hold must not come back as a negative row count.
            final long steps = Long.divideUnsigned(end >= start ? end - start : start - end, Math.abs(step));
            this.size = steps < 0 || steps == Long.MAX_VALUE ? Long.MAX_VALUE : steps + 1;
            this.start = start;
            this.step = step;
            toTop();
        }

        void toTop() {
            rowIndex = 0;
            value = valueAt(-1);
        }

        /**
         * Every row of the series fits in a long even when the span between the ends does not. The multiply may wrap
         * on the way there; two's complement carries it back, so the sum is exact for every row the size admits.
         */
        long valueAt(long index) {
            return start + step * index;
        }
    }

    /**
     * Produces the rows of a series in batches, walking the series as the record cursor of its variant does.
     */
    abstract static class SeriesBatchSource implements BatchSource {
        private final BatchView batch;
        private final AbstractGenerateSeriesRecordCursorFactory factory;
        private final int type;
        private boolean isExhausted;

        SeriesBatchSource(AbstractGenerateSeriesRecordCursorFactory factory, IntList columnIndexes) {
            assert columnIndexes.size() == 0 || columnIndexes.size() == 1 && columnIndexes.getQuick(0) == 0;
            this.factory = factory;
            this.type = columnIndexes.size() > 0 ? factory.getMetadata().getColumnType(0) : ColumnType.UNDEFINED;
            this.batch = new BatchView(columnIndexes.size());
        }

        @Override
        public void close() {
            Misc.free(batch);
            Misc.free(factory);
        }

        @Override
        public @Nullable BatchView next() {
            if (isExhausted) {
                return null;
            }
            final ColumnBuffer buffer = type != ColumnType.UNDEFINED ? batch.getBuffer(0, type) : null;
            if (buffer != null) {
                buffer.clear();
            }
            int rowCount = 0;
            while (rowCount < BatchRuntime.BATCH_ROW_COUNT && nextRow()) {
                if (buffer != null) {
                    append(buffer);
                }
                rowCount++;
            }
            // a walk past its end may wrap back into the range, so it is not asked again
            isExhausted = rowCount < BatchRuntime.BATCH_ROW_COUNT;
            if (rowCount == 0) {
                return null;
            }
            if (buffer != null) {
                buffer.publish(batch.getColumn(0), null);
            }
            batch.setRowCount(rowCount);
            return batch;
        }

        /**
         * Evaluates the arguments in a step of the open that can suspend at their waits.
         */
        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            batch.open(open.getExecutionContext().getMemoryTracker());
            isExhausted = false;
            open.await(this::evaluateArguments);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return batch.release(factory.arguments.release(failure));
        }

        abstract void append(ColumnBuffer buffer);

        abstract boolean nextRow();

        abstract void openSeries(SqlExecutionContext executionContext) throws SqlException;

        private void evaluateArguments(BatchOpen open) throws SqlException {
            openSeries(open.getExecutionContext());
            factory.arguments.close();
        }
    }
}
