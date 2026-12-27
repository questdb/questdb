/*******************************************************************************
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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.DoubleSort;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

public class MultiPercentileContDoubleWindowFunctionFactory extends AbstractWindowFunctionFactory {

    private static final ArrayColumnTypes COLUMN_TYPES = new ArrayColumnTypes();
    private static final String NAME = "percentile_cont";
    private static final String SIGNATURE = NAME + "(DD[])";

    @Override
    public int bindWindow(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression percentilesArg = args.getQuick(1);
        final int percentilesPos = argPositions.getQuick(1);

        if (!percentilesArg.isConstant()) {
            throw SqlException.$(percentilesPos, "percentile argument must be a constant");
        }
        if (ColumnType.decodeWeakArrayDimensionality(percentilesArg.getDataType()) > 1) {
            throw SqlException.$(percentilesPos, "array is not one-dimensional");
        }

        windowContext.validate(position, false);

        if (!windowContext.isDefaultFrame() || windowContext.isOrdered()) {
            throw SqlException.$(position, name()).put(" window function only supports whole partition frames");
        }
        return BoundExpression.MULTI_PASS;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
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
        Function arg = args.getQuick(0);
        Function percentilesFunc = args.getQuick(1);
        int percentilesPos = argPositions.getQuick(1);

        if (!percentilesFunc.isConstant()) {
            throw SqlException.$(percentilesPos, "percentile argument must be a constant");
        }
        if (ColumnType.decodeWeakArrayDimensionality(percentilesFunc.getType()) > 1) {
            throw SqlException.$(percentilesPos, "array is not one-dimensional");
        }

        WindowContext windowContext = sqlExecutionContext.getWindowContext();
        windowContext.validate(position, false);

        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        // Percentile functions only support default frame over whole partition
        // Default frame is whole partition when there's no ORDER BY
        if (!windowContext.isDefaultFrame() || windowContext.isOrdered()) {
            throw SqlException.$(position, name()).put(" window function only supports whole partition frames");
        }

        if (partitionByRecord != null) {
            Map map = MapFactory.createUnorderedMap(
                    configuration,
                    partitionByKeyTypes,
                    COLUMN_TYPES
            );
            return new MultiPercentileContOverPartitionFunction(
                    map,
                    partitionByRecord,
                    partitionBySink,
                    arg,
                    percentilesFunc,
                    percentilesPos,
                    configuration,
                    name()
            );
        } else {
            return new MultiPercentileContOverWholeResultSetFunction(arg, percentilesFunc, percentilesPos, configuration, name());
        }
    }

    /**
     * The name this function reports in errors and in the query plan. The quantile_cont alias
     * overrides it, so a query that calls the alias sees the name it used.
     */
    protected String name() {
        return NAME;
    }

    // Handles percentile_cont() over (partition by x) with multiple percentiles
    static class MultiPercentileContOverPartitionFunction extends BasePartitionedWindowFunction implements WindowArrayFunction {
        private static final long CAPACITY_OFFSET = 0;
        private static final long DATA_OFFSET = 16;
        private static final int INITIAL_CAPACITY = 16;
        private static final long SIZE_OFFSET_BLOCK = 8;

        private final MemoryARW listMemory;
        private final String name;
        private final Function percentilesFunc;
        private final int percentilesPos;
        private final MemoryARW resultMemory;
        private final int type;
        private int[] indices = new int[0];
        private DirectArray result;

        public MultiPercentileContOverPartitionFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                Function arg,
                Function percentilesFunc,
                int percentilesPos,
                CairoConfiguration configuration,
                String name
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.name = name;
            this.percentilesFunc = percentilesFunc;
            this.percentilesPos = percentilesPos;
            this.listMemory = Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
            this.resultMemory = Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
            this.type = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        }

        @Override
        public void close() {
            super.close();
            Misc.free(percentilesFunc);
            Misc.free(listMemory);
            Misc.free(resultMemory);
            Misc.free(result);
        }

        @Override
        public void cursorClosed() {
            Throwable failure = null;
            try {
                super.cursorClosed();
            } catch (Throwable th) {
                failure = th;
            }
            CairoException.rethrowCleanupFailure(Function.cursorClosedBestEffort(failure, percentilesFunc));
        }

        @Override
        public ArrayView getArray(Record rec) {
            partitionByRecord.of(rec);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();

            if (result == null) {
                result = new DirectArray();
            }

            if (value != null) {
                long resultPtr = value.getLong(0);
                long resultCount = resultMemory.getLong(resultPtr);

                // ofNull() for a row of an all-NULL partition resets the type and shape,
                // so every non-NULL row must set the type again before sizing the array
                result.setType(type);
                result.setDimLen(0, (int) resultCount);
                result.applyShape();

                for (int i = 0; i < resultCount; i++) {
                    result.putDouble(i, resultMemory.getDouble(resultPtr + 8 + i * 8L));
                }
                return result;
            }

            result.ofNull();
            return result;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void init(io.questdb.cairo.sql.SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            percentilesFunc.init(symbolTableSource, executionContext);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                partitionByRecord.of(record);
                MapKey key = map.withKey();
                key.put(partitionByRecord, partitionBySink);
                MapValue value = key.createValue();

                long listPtr;

                if (value.isNew()) {
                    // Allocate: [capacity(8) | size(8) | data(INITIAL_CAPACITY * 8)]
                    long bytes = DATA_OFFSET + INITIAL_CAPACITY * 8L;
                    listPtr = listMemory.appendAddressFor(bytes) - listMemory.getPageAddress(0);
                    listMemory.putLong(listPtr + CAPACITY_OFFSET, INITIAL_CAPACITY);
                    listMemory.putLong(listPtr + SIZE_OFFSET_BLOCK, 1);
                    listMemory.putDouble(listPtr + DATA_OFFSET, d);
                } else {
                    listPtr = value.getLong(0);
                    long size = listMemory.getLong(listPtr + SIZE_OFFSET_BLOCK);
                    long capacity = listMemory.getLong(listPtr + CAPACITY_OFFSET);

                    if (size >= capacity) {
                        // Grow: allocate 2x capacity, copy values via memcpy, abandon old block
                        long newCapacity = capacity * 2;
                        long bytes = DATA_OFFSET + newCapacity * 8L;
                        long newPtr = listMemory.appendAddressFor(bytes) - listMemory.getPageAddress(0);
                        listMemory.putLong(newPtr + CAPACITY_OFFSET, newCapacity);
                        listMemory.putLong(newPtr + SIZE_OFFSET_BLOCK, size + 1);
                        long baseAddr = listMemory.getPageAddress(0);
                        Vect.memcpy(baseAddr + newPtr + DATA_OFFSET, baseAddr + listPtr + DATA_OFFSET, size * 8);
                        listMemory.putDouble(newPtr + DATA_OFFSET + size * 8, d);
                        listPtr = newPtr;
                    } else {
                        // Append in-place: capacity allows it
                        listMemory.putDouble(listPtr + DATA_OFFSET + size * 8, d);
                        listMemory.putLong(listPtr + SIZE_OFFSET_BLOCK, size + 1);
                    }
                }

                value.putLong(0, listPtr);
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            // Write the array result to the WindowSPI at the correct column position
            spi.putArray(recordOffset, columnIndex, getArray(record));
        }

        @Override
        public void preparePass2() {
            // Sort all lists and calculate percentiles for each percentile value
            RecordCursor cursor = map.getCursor();
            MapRecord record = map.getRecord();

            while (cursor.hasNext()) {
                MapValue value = record.getValue();
                long listPtr = value.getLong(0);
                long size = listMemory.getLong(listPtr + SIZE_OFFSET_BLOCK);

                if (size > 0) {
                    // Get percentiles array
                    ArrayView percentiles = percentilesFunc.getArray(record);
                    int percentileCount = SqlUtil.getPercentileCount(percentiles, percentilesPos);

                    // Select only the order statistics needed for interpolation
                    // instead of sorting the whole list
                    int indexCount = percentileCount * 2;
                    if (indices.length < indexCount) {
                        indices = new int[indexCount];
                    }
                    for (int i = 0; i < percentileCount; i++) {
                        double percentile = SqlUtil.getPercentile(percentiles, i, percentilesPos);
                        double position = percentile * (size - 1);
                        indices[i * 2] = (int) Math.floor(position);
                        indices[i * 2 + 1] = (int) Math.ceil(position);
                    }
                    Arrays.sort(indices, 0, indexCount);
                    DoubleSort.quickSelectMultiple(
                            listMemory.getPageAddress(0) + listPtr + DATA_OFFSET,
                            0,
                            size - 1,
                            indices,
                            0,
                            indexCount
                    );

                    // Allocate result array: count (8 bytes) + percentile values
                    long resultPtr = resultMemory.appendAddressFor(8 + percentileCount * 8L) - resultMemory.getPageAddress(0);
                    resultMemory.putLong(resultPtr, percentileCount);

                    // Calculate each percentile with interpolation
                    for (int i = 0; i < percentileCount; i++) {
                        double percentile = SqlUtil.getPercentile(percentiles, i, percentilesPos);

                        // Calculate continuous percentile with interpolation
                        double position = percentile * (size - 1);
                        long lowerIndex = (long) Math.floor(position);
                        long upperIndex = (long) Math.ceil(position);

                        double resultValue;
                        if (lowerIndex == upperIndex) {
                            resultValue = listMemory.getDouble(listPtr + DATA_OFFSET + lowerIndex * 8L);
                        } else {
                            double lowerValue = listMemory.getDouble(listPtr + DATA_OFFSET + lowerIndex * 8L);
                            double upperValue = listMemory.getDouble(listPtr + DATA_OFFSET + upperIndex * 8L);
                            resultValue = SqlUtil.interpolatePercentile(lowerValue, upperValue, position - lowerIndex);
                        }
                        resultMemory.putDouble(resultPtr + 8 + i * 8L, resultValue);
                    }

                    // Update map value to point to result
                    value.putLong(0, resultPtr);
                }
            }
        }

        @Override
        public void reopen() {
            super.reopen();
            listMemory.close();
            resultMemory.close();
            result = Misc.free(result);
        }

        @Override
        public void reset() {
            super.reset();
            Misc.free(listMemory);
            Misc.free(resultMemory);
            result = Misc.free(result);
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            listMemory.setMemoryTracker(tracker);
            resultMemory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(", ").val(percentilesFunc).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            listMemory.truncate();
            resultMemory.truncate();
            result = Misc.free(result);
        }

    }

    // Handles percentile_cont() over () - whole result set with multiple percentiles
    static class MultiPercentileContOverWholeResultSetFunction extends BaseWindowFunction implements Reopenable, WindowArrayFunction {
        private final MemoryARW listMemory;
        private final String name;
        private final Function percentilesFunc;
        private final int percentilesPos;
        private final int type;
        private int[] indices = new int[0];
        private boolean isResultValid;
        private DirectArray result;
        private double[] results;
        private long size;

        public MultiPercentileContOverWholeResultSetFunction(Function arg, Function percentilesFunc, int percentilesPos, CairoConfiguration configuration, String name) {
            super(arg);
            this.name = name;
            this.percentilesFunc = percentilesFunc;
            this.percentilesPos = percentilesPos;
            this.listMemory = Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
            this.type = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        }

        @Override
        public void close() {
            super.close();
            Misc.free(percentilesFunc);
            Misc.free(listMemory);
            Misc.free(result);
            results = null;
        }

        @Override
        public void cursorClosed() {
            Throwable failure = null;
            try {
                super.cursorClosed();
            } catch (Throwable th) {
                failure = th;
            }
            CairoException.rethrowCleanupFailure(Function.cursorClosedBestEffort(failure, percentilesFunc));
        }

        @Override
        public ArrayView getArray(Record rec) {
            if (result == null) {
                result = new DirectArray();
                result.setType(type);
            }

            if (isResultValid) {
                result.setDimLen(0, results.length);
                result.applyShape();
                for (int i = 0; i < results.length; i++) {
                    result.putDouble(i, results[i]);
                }
                return result;
            }

            result.ofNull();
            return result;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void init(io.questdb.cairo.sql.SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            percentilesFunc.init(symbolTableSource, executionContext);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                listMemory.putDouble(size * 8, d);
                size++;
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            // Write the array result to the WindowSPI at the correct column position
            spi.putArray(recordOffset, columnIndex, getArray(record));
        }

        @Override
        public void preparePass2() {
            if (size == 0) {
                isResultValid = false;
                return;
            }

            ArrayView percentiles = percentilesFunc.getArray(null);
            int percentileCount = SqlUtil.getPercentileCount(percentiles, percentilesPos);

            // Select only the order statistics needed for interpolation instead
            // of sorting the whole list
            int indexCount = percentileCount * 2;
            if (indices.length < indexCount) {
                indices = new int[indexCount];
            }
            for (int i = 0; i < percentileCount; i++) {
                double percentile = SqlUtil.getPercentile(percentiles, i, percentilesPos);
                double position = percentile * (size - 1);
                indices[i * 2] = (int) Math.floor(position);
                indices[i * 2 + 1] = (int) Math.ceil(position);
            }
            Arrays.sort(indices, 0, indexCount);
            DoubleSort.quickSelectMultiple(listMemory.getPageAddress(0), 0, size - 1, indices, 0, indexCount);

            // Pre-allocate or reuse results array
            if (results == null || results.length < percentileCount) {
                results = new double[percentileCount];
            }

            for (int i = 0; i < percentileCount; i++) {
                double percentile = SqlUtil.getPercentile(percentiles, i, percentilesPos);

                // Calculate continuous percentile with interpolation
                double position = percentile * (size - 1);
                long lowerIndex = (long) Math.floor(position);
                long upperIndex = (long) Math.ceil(position);

                if (lowerIndex == upperIndex) {
                    results[i] = listMemory.getDouble(lowerIndex * 8L);
                } else {
                    double lowerValue = listMemory.getDouble(lowerIndex * 8L);
                    double upperValue = listMemory.getDouble(upperIndex * 8L);
                    results[i] = SqlUtil.interpolatePercentile(lowerValue, upperValue, position - lowerIndex);
                }
            }

            isResultValid = true;
        }

        @Override
        public void reopen() {
            listMemory.close();
            size = 0;
            result = Misc.free(result);
            isResultValid = false;
        }

        @Override
        public void reset() {
            super.reset();
            Misc.free(listMemory);
            size = 0;
            result = Misc.free(result);
            isResultValid = false;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            listMemory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(", ").val(percentilesFunc).val(')');
            sink.val(" over ()");
        }

        @Override
        public void toTop() {
            super.toTop();
            listMemory.truncate();
            size = 0;
            result = Misc.free(result);
            isResultValid = false;
        }
    }

    static {
        COLUMN_TYPES.add(ColumnType.LONG); // list pointer
    }
}
