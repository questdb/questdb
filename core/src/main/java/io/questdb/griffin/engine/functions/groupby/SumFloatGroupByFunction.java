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

package io.questdb.griffin.engine.functions.groupby;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByBatchKernels;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.NotNull;

public class SumFloatGroupByFunction extends FloatFunction implements GroupByFunction, UnaryFunction {
    // A group holds this NaN once Infinity and -Infinity meet. A plain NaN means no value yet, which later values replace.
    // They must not replace this one: a group's result would then depend on how the parallel plan split its rows.
    private static final float INVALID_SUM = Float.intBitsToFloat(0x7FC0_0001);
    private static final int NO_VALUE_BITS = Float.floatToRawIntBits(Float.NaN);
    private final Function arg;
    private final int argColumnIndex;
    private int valueIndex;

    public SumFloatGroupByFunction(@NotNull Function arg) {
        this.arg = arg;
        this.argColumnIndex = GroupByUtils.directArgColumnIndex(arg, ColumnType.FLOAT);
    }

    @Override
    public void computeBatch(MapValue mapValue, long dataAddr, int rowCount, long startRowId) {
        if (rowCount > 0) {
            float acc = 0.0f;
            boolean hasValue = false;
            final long hi = dataAddr + rowCount * (long) Float.BYTES;
            for (; dataAddr < hi; dataAddr += Float.BYTES) {
                final float value = Unsafe.getFloat(dataAddr);
                if (!Float.isNaN(value)) {
                    acc += value;
                    hasValue = true;
                }
            }
            if (hasValue) {
                final float existing = mapValue.getFloat(valueIndex);
                mapValue.putFloat(valueIndex, add(existing, acc));
            }
        }
    }

    @Override
    public void computeBatchKernel(MapValue mapValue, int rowCount, GroupByBatchKernels.Args args) {
        // computeNext() per row, with the value held in a local
        final long valuesAddr = args.address(0);
        float sum = mapValue.getFloat(valueIndex);
        for (int i = 0; i < rowCount; i++) {
            final float value = Unsafe.getFloat(valuesAddr + ((long) i << 2));
            if (!Float.isNaN(value)) {
                sum = add(sum, value);
            }
        }
        mapValue.putFloat(valueIndex, sum);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        final float value = arg.getFloat(record);
        mapValue.putFloat(valueIndex, Float.isNaN(value) ? Float.NaN : value);
    }

    @Override
    public void computeKeyedBatch(
            PageFrameMemoryRecord record,
            FlyweightPackedMapValue mapValue,
            long baseValueAddr,
            long batchAddr,
            long rowCount,
            long baseRowId
    ) {
        final long valueColumnOffset = mapValue.getOffset(valueIndex);
        // Fast path: arg is a direct float column with data on the current frame.
        // Zero page address means a column top; fall through to the record-based path.
        final long argAddr = argColumnIndex >= 0 ? record.getPageAddress(argColumnIndex) : 0;
        if (argAddr != 0) {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                final long rowIndex = Map.decodeBatchRowIndex(encoded);
                final float value = Unsafe.getFloat(argAddr + (rowIndex << 2));
                if (!Float.isNaN(value)) {
                    final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                    final float current = Unsafe.getFloat(addr);
                    Unsafe.putFloat(addr, add(current, value));
                }
            }
        } else {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                record.setRowIndex(Map.decodeBatchRowIndex(encoded));
                final float value = arg.getFloat(record);
                if (!Float.isNaN(value)) {
                    final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                    final float current = Unsafe.getFloat(addr);
                    Unsafe.putFloat(addr, add(current, value));
                }
            }
        }
    }

    @Override
    public void computeKeyedBatchKernel(
            FlyweightPackedMapValue mapValue,
            long baseValueAddr,
            long batchAddr,
            int rowCount,
            GroupByBatchKernels.Args args
    ) {
        final long valuesAddr = args.address(0);
        final long valueColumnOffset = mapValue.getOffset(valueIndex);
        for (int i = 0; i < rowCount; i++) {
            final long encoded = Unsafe.getLong(batchAddr + ((long) i << 3));
            final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
            final float value = Unsafe.getFloat(valuesAddr + ((long) i << 2));
            if (Map.isNewBatchEntry(encoded)) {
                // as computeKeyedBatch(): a NULL first value leaves the empty value, the canonical NaN
                Unsafe.putFloat(addr, !Float.isNaN(value) ? value : Float.NaN);
            } else if (!Float.isNaN(value)) {
                Unsafe.putFloat(addr, add(Unsafe.getFloat(addr), value));
            }
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final float value = arg.getFloat(record);
        if (!Float.isNaN(value)) {
            final float sum = mapValue.getFloat(valueIndex);
            mapValue.putFloat(valueIndex, add(sum, value));
        }
    }

    @Override
    public Function getArg() {
        return arg;
    }

    @Override
    public Function getBatchKernelArg(int index) {
        return arg;
    }

    @Override
    public int getBatchKernelArgCount() {
        // a direct FLOAT column already has the tight loops of computeKeyedBatch() and computeBatch()
        return argColumnIndex < 0 ? 1 : 0;
    }

    @Override
    public int getBatchKernelArgType(int index) {
        return ColumnType.FLOAT;
    }

    @Override
    public float getFloat(Record rec) {
        final float sum = rec.getFloat(valueIndex);
        return Float.isNaN(sum) ? Float.NaN : sum;
    }

    @Override
    public String getName() {
        return "sum";
    }

    @Override
    public int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_ALL;
    }

    @Override
    public int getValueIndex() {
        return valueIndex;
    }

    @Override
    public void initValueIndex(int valueIndex) {
        this.valueIndex = valueIndex;
    }

    @Override
    public void initValueTypes(ArrayColumnTypes columnTypes) {
        this.valueIndex = columnTypes.getColumnCount();
        columnTypes.add(ColumnType.FLOAT);
    }

    @Override
    public boolean isConstant() {
        return false;
    }

    @Override
    public boolean isFixedSizeState() {
        return true;
    }

    @Override
    public boolean isOrderSensitive() {
        return false;
    }

    @Override
    public boolean isThreadSafe() {
        return UnaryFunction.super.isThreadSafe();
    }

    @Override
    public void merge(MapValue destValue, MapValue srcValue) {
        final float srcSum = srcValue.getFloat(valueIndex);
        if (!isNoValue(srcSum)) {
            final float destSum = destValue.getFloat(valueIndex);
            destValue.putFloat(valueIndex, add(destSum, srcSum));
        }
    }

    @Override
    public void setFloat(MapValue mapValue, float value) {
        mapValue.putFloat(valueIndex, value);
    }

    @Override
    public void setNull(MapValue mapValue) {
        mapValue.putFloat(valueIndex, Float.NaN);
    }

    @Override
    public boolean supportsBatchComputation() {
        return true;
    }

    @Override
    public boolean supportsParallelism() {
        return UnaryFunction.super.supportsParallelism();
    }

    @Override
    public boolean isStateSelfContained() {
        return true;
    }

    private static float add(float sum, float value) {
        final float result = sum + value;
        if (Float.isNaN(result)) {
            return isNoValue(sum) && !Float.isNaN(value) ? value : INVALID_SUM;
        }
        return result;
    }

    private static boolean isNoValue(float sum) {
        return Float.floatToRawIntBits(sum) == NO_VALUE_BITS;
    }
}
