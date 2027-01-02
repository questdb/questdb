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

package io.questdb.griffin.engine.functions.window;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowAccumulatorProjection;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;

public class SumDoubleWindowFunctionFactory extends AbstractWindowFunctionFactory.ResumableArguments implements AbstractWindowFunctionFactory.RowsFrames {

    private static final String NAME = "sum";
    private static final LiveViewWindowFunctionPlan.Renderer RUNNING_PLAN = LiveViewWindowFunctionPlan.running(NAME);
    private static final String SIGNATURE = NAME + "(D)";

    @Override
    public int bindWindow(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return bindStandardFrameWindow(position, windowContext, supportNullsDesc());
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.DOUBLE;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isFrameAggregate() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        WindowContext windowContext = sqlExecutionContext.getWindowContext();
        windowContext.validate(position, supportNullsDesc());
        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();
        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (rowsHi < rowsLo) {
            return new DoubleNullFunction(args.get(0),
                    NAME,
                    rowsLo,
                    rowsHi,
                    framingMode == WindowExpression.FRAMING_RANGE,
                    partitionByRecord);
        }
        validateRowsBounds(windowContext);

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                // moving sum over whole partition (no order by, default frame) or (order by, unbounded preceding to unbounded following)
                if (windowContext.isWholePartitionFrame()) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            AvgDoubleWindowFunctionFactory.AVG_COLUMN_TYPES
                    );

                    return new SumOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0)
                    );
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = AvgDoubleWindowFunctionFactory.newRunningSumCountMap(configuration, partitionByKeyTypes, liveView);

                    // same as for rows because calculation stops at current rows even if there are 'equal' following rows
                    return new SumOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            partitionByKeyTypes,
                            liveView,
                            configuration
                    );
                } // range between [unbounded | x] preceding and [x preceding | current row]
                else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }

                    int timestampIndex = windowContext.getTimestampIndex();

                    final boolean liveView = windowContext.isLiveView();
                    Map map = null;
                    MemoryARW mem = null;
                    try {
                        map = AvgDoubleWindowFunctionFactory.newRangeSumCountMap(configuration, partitionByKeyTypes, liveView);
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );

                        // moving sum over range between timestamp - rowsLo and timestamp + rowsHi (inclusive)
                        return new SumOverPartitionRangeFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                configuration.getSqlWindowInitialRangeBufferSize(),
                                timestampIndex,
                                partitionByKeyTypes,
                                liveView,
                                configuration
                        );
                    } catch (Throwable th) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw th;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                // between unbounded preceding and current row
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = AvgDoubleWindowFunctionFactory.newRunningSumCountMap(configuration, partitionByKeyTypes, liveView);

                    return new SumOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            partitionByKeyTypes,
                            liveView,
                            configuration
                    );
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, partitionByRecord.getFunctions()));
                    return new SumOverCurrentRowFunction(args.get(0));
                } // whole partition
                else if (windowContext.isWholePartitionFrame()) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            AvgDoubleWindowFunctionFactory.AVG_COLUMN_TYPES
                    );

                    return new SumOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0)
                    );
                }
                // between [unbounded | x] preceding and [x preceding | current row]
                else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = null;
                    MemoryARW mem = null;
                    try {
                        map = AvgDoubleWindowFunctionFactory.newRowsSumCountMap(configuration, partitionByKeyTypes, liveView);
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );

                        // moving sum over preceding N rows
                        return new SumOverPartitionRowsFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                partitionByKeyTypes,
                                liveView
                        );
                    } catch (Throwable th) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw th;
                    }
                }
            }
        } else { // no partition key
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isWholePartitionFrame()) {
                    return new SumOverWholeResultSetFunction(args.get(0));
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    // same as for rows because calculation stops at current rows even if there are 'equal' following rows
                    return new SumOverUnboundedRowsFrameFunction(args.get(0));
                } // range between [unbounded | x] preceding and [x preceding | current row]
                else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }

                    int timestampIndex = windowContext.getTimestampIndex();

                    // moving sum over range between timestamp - rowsLo and timestamp + rowsHi (inclusive)
                    return new SumOverRangeFrameFunction(
                            rowsLo,
                            rowsHi,
                            args.get(0),
                            configuration,
                            timestampIndex
                    );
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                //between unbounded preceding and current row
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new SumOverUnboundedRowsFrameFunction(args.get(0));
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    return new SumOverCurrentRowFunction(args.get(0));
                } // whole result set
                else if (windowContext.isWholePartitionFrame()) {
                    return new SumOverWholeResultSetFunction(args.get(0));
                } // between [unbounded | x] preceding and [x preceding | current row]
                else {
                    MemoryARW mem = Vm.getCARWInstance(
                            configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(),
                            MemoryTag.NATIVE_CIRCULAR_BUFFER
                    );

                    return new SumOverRowsFrameFunction(
                            args.get(0),
                            rowsLo,
                            rowsHi,
                            mem
                    );
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    // (rows between current row and current row) processes 1-element-big set, so simply it returns expression value
    static class SumOverCurrentRowFunction extends AvgDoubleWindowFunctionFactory.AvgOverCurrentRowFunction {
        SumOverCurrentRowFunction(Function arg) {
            super(arg);
        }

        @Override
        public String getName() {
            return NAME;
        }
    }

    // handles sum() over (partition by x)
    // order by is absent so default frame mode includes all rows in partition
    static class SumOverPartitionFunction extends AvgDoubleWindowFunctionFactory.AvgOverPartitionFunction {

        public SumOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg) {
            super(map, partitionByRecord, partitionBySink, arg);
        }

        @Override
        public String getName() {
            return NAME;
        }

        /**
         * Finalizes nothing: pass 1 already left the slot holding the sum, which
         * {@code getDouble} reads back. It stays an override because inheriting {@code avg}'s
         * would divide the sum by the count.
         */
        @Override
        public void preparePass2() {
        }

        @Override
        public void projectWindowState(Record record, MapValue value) {
            windowStateResult = value.getLong(windowStateNonNullCountSlot) != 0
                    ? value.getDouble(windowStateSumSlot)
                    : Double.NaN;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_SUM;
        }
    }

    // Handles sum() over (partition by x order by ts range between [unbounded | y] preceding and [z preceding | current row])
    // Removable cumulative aggregation with timestamp & value stored in resizable ring buffers
    // When lower bound is unbounded we add but immediately discard any values that enter the frame so buffer should only contain values
    // between upper bound and current row's value.
    public static class SumOverPartitionRangeFrameFunction extends AvgDoubleWindowFunctionFactory.AvgOverPartitionRangeFrameFunction {

        public SumOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, rangeLo, rangeHi, arg, memory, initialBufferSize, timestampIdx,
                    partitionByKeyTypes, liveView, configuration);
        }

        @Override
        public double getDouble(Record rec) {
            return sum;
        }

        @Override
        public String getName() {
            return NAME;
        }

        /**
         * The total rather than the average, which the inherited {@code pass1} writes. Its
         * counterpart on the ROWS spelling below has always been here; this one was missing, so
         * the cached cursors - the only callers of {@code pass1} - answered a bounded-RANGE
         * {@code sum} with the {@code avg} of the same frame. Bound or not: a bound function's
         * {@code computeNext} returns at once and {@code sum} is what
         * {@code projectWindowState} has just materialized.
         */
        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), sum);
        }

        /**
         * The total rather than the average, off the component the superclass declares and
         * maintains - the bounded-RANGE counterpart of the ROWS pair below.
         */
        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_SUM;
        }
    }

    // handles sum() over (partition by x [order by o] rows between y and z)
    // removable cumulative aggregation
    public static class SumOverPartitionRowsFrameFunction extends AvgDoubleWindowFunctionFactory.AvgOverPartitionRowsFrameFunction {
        public SumOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, rowsLo, rowsHi, arg, memory,
                    partitionByKeyTypes, liveView);
        }

        @Override
        public double getDouble(Record rec) {
            return sum;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), sum);
        }

        /**
         * The total rather than the average, off the component the superclass declares and
         * maintains. The one thing this output does not share with the {@code avg} beside it: a
         * bounded frame's {@code (sum, count)} pair is one state and two readings of it, exactly
         * as the cumulative pair is.
         */
        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_SUM;
        }
    }

    // Handles sum() over ([order by ts] range between [unbounded | x] preceding and [ x preceding | current row ] ); no partition by key
    // When lower bound is unbounded we add but immediately discard any values that enter the frame so buffer should only contain values
    // between upper bound and current row's value .
    public static class SumOverRangeFrameFunction extends AvgDoubleWindowFunctionFactory.AvgOverRangeFrameFunction {
        public SumOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx
        ) {
            super(rangeLo, rangeHi, arg, configuration, timestampIdx);
        }

        public SumOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                long initialCapacity,
                MemoryARW memory,
                int timestampIdx
        ) {
            super(rangeLo, rangeHi, arg, initialCapacity, memory, timestampIdx);
        }


        @Override
        public double getDouble(Record rec) {
            return externalSum;
        }

        @Override
        public String getName() {
            return NAME;
        }

        /**
         * The total rather than the average, which the inherited {@code pass1} writes. Its
         * counterpart on the ROWS spelling below has always been here; this one was missing, so
         * the cached cursors - the only callers of {@code pass1} - answered a bounded-RANGE
         * {@code sum} with the {@code avg} of the same frame.
         */
        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), externalSum);
        }
    }

    // Handles sum() over ([order by o] rows between y and z); there's no partition by.
    // Removable cumulative aggregation.
    public static class SumOverRowsFrameFunction extends AvgDoubleWindowFunctionFactory.AvgOverRowsFrameFunction {

        public SumOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory) {
            super(arg, rowsLo, rowsHi, memory);
        }

        @Override
        public double getDouble(Record rec) {
            return externalSum;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), externalSum);
        }

        @Override
        public void toTop() {
            super.toTop();
            externalSum = 0;
        }
    }

    // Handles:
    // - sum(a) over (partition by x rows between unbounded preceding and current row)
    // - sum(a) over (partition by x order by ts range between unbounded preceding and current row)
    // Doesn't require value buffering.
    static class SumOverUnboundedPartitionRowsFrameFunction extends AvgDoubleWindowFunctionFactory.AvgOverUnboundedPartitionRowsFrameFunction {
        public SumOverUnboundedPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                Function arg,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg, partitionByKeyTypes, liveView, configuration);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_SUM;
        }

        /**
         * The image is {@code (sum, nonNullCount)}; an unbounded frame start retains no rows.
         */
        @Override
        public int checkpointStateFixedLength() {
            return Double.BYTES + Long.BYTES;
        }

        @Override
        protected LiveViewWindowFunctionPlan.Renderer planRenderer() {
            return RUNNING_PLAN;
        }

        @Override
        protected double projectNonNull(double sum, long count) {
            return sum;
        }
    }

    // Handles sum() over (rows between unbounded preceding and current row); there's no partition by.
    public static class SumOverUnboundedRowsFrameFunction extends BaseWindowFunction implements WindowDoubleFunction {

        private long count = 0;
        private double externalSum;
        private double sum = 0.0;

        public SumOverUnboundedRowsFrameFunction(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(Record record) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                sum += d;
                count++;
            }

            externalSum = count != 0 ? sum : Double.NaN;
        }

        @Override
        public double getDouble(Record rec) {
            return externalSum;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), externalSum);
        }

        @Override
        public void reset() {
            super.reset();
            externalSum = Double.NaN;
            count = 0;
            sum = 0.0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(NAME);
            sink.val('(').val(arg).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();

            externalSum = Double.NaN;
            count = 0;
            sum = 0.0;
        }
    }

    // sum() over () - empty clause, no partition by no order by, no frame == default frame
    static class SumOverWholeResultSetFunction extends BaseWindowFunction implements WindowDoubleFunction {
        private long count;
        private double externalSum;
        private double sum;

        public SumOverWholeResultSetFunction(Function arg) {
            super(arg);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                sum += d;
                count++;
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), externalSum);
        }

        @Override
        public void preparePass2() {
            externalSum = count > 0 ? sum : Double.NaN;
        }

        @Override
        public void reset() {
            super.reset();
            externalSum = Double.NaN;
            count = 0;
            sum = 0.0;
        }

        @Override
        public void toTop() {
            super.toTop();

            externalSum = Double.NaN;
            count = 0;
            sum = 0.0;
        }
    }
}
