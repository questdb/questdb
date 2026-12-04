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
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByBatchKernels;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;

public class SumDoubleGroupByFunction extends DoubleFunction implements GroupByFunction, UnaryFunction {
    // A group holds this NaN once Infinity and -Infinity meet. A plain NaN means no value yet, which later values replace.
    // They must not replace this one: a group's result would then depend on how the parallel plan split its rows.
    private static final double INVALID_SUM = Double.longBitsToDouble(0x7FF8_0000_0000_0001L);
    private static final long NO_VALUE_BITS = Double.doubleToRawLongBits(Double.NaN);
    private final Function arg;
    private final int argColumnIndex;
    private int valueIndex;

    public SumDoubleGroupByFunction(@NotNull Function arg) {
        this.arg = arg;
        this.argColumnIndex = GroupByUtils.directArgColumnIndex(arg, ColumnType.DOUBLE);
    }

    @Override
    public void computeBatch(MapValue mapValue, long dataAddr, int rowCount, long startRowId) {
        if (rowCount > 0) {
            final double existing = mapValue.getDouble(valueIndex);
            final double batchSum = Vect.sumDoubleAcc(dataAddr, rowCount, mapValue.getAddress(valueIndex));
            // sumDoubleAcc overwrites the value with the batch count, which tells a batch without values from a NaN sum
            final boolean hasValue = mapValue.getLong(valueIndex) > 0;
            mapValue.putDouble(valueIndex, hasValue ? add(existing, batchSum) : existing);
        }
    }

    @Override
    public void computeBatchKernel(MapValue mapValue, int rowCount, GroupByBatchKernels.Args args) {
        // computeNext() per row, with the value held in a local
        final long valuesAddr = args.address(0);
        double sum = mapValue.getDouble(valueIndex);
        for (int i = 0; i < rowCount; i++) {
            final double value = Unsafe.getDouble(valuesAddr + ((long) i << 3));
            if (!Double.isNaN(value)) {
                sum = add(sum, value);
            }
        }
        mapValue.putDouble(valueIndex, sum);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        final double value = arg.getDouble(record);
        mapValue.putDouble(valueIndex, Double.isNaN(value) ? Double.NaN : value);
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
        // Fast path: arg is a direct double column with data on the current frame.
        // Zero page address means a column top; fall through to the record-based path.
        final long argAddr = argColumnIndex >= 0 ? record.getPageAddress(argColumnIndex) : 0;
        if (argAddr != 0) {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                final long rowIndex = Map.decodeBatchRowIndex(encoded);
                final double value = Unsafe.getDouble(argAddr + (rowIndex << 3));
                if (!Double.isNaN(value)) {
                    final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                    final double current = Unsafe.getDouble(addr);
                    Unsafe.putDouble(addr, add(current, value));
                }
            }
        } else {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                record.setRowIndex(Map.decodeBatchRowIndex(encoded));
                final double value = arg.getDouble(record);
                if (!Double.isNaN(value)) {
                    final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                    final double current = Unsafe.getDouble(addr);
                    Unsafe.putDouble(addr, add(current, value));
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
            final double value = Unsafe.getDouble(valuesAddr + ((long) i << 3));
            if (Map.isNewBatchEntry(encoded)) {
                // as computeKeyedBatch(): a NULL first value leaves the empty value, the canonical NaN
                Unsafe.putDouble(addr, !Double.isNaN(value) ? value : Double.NaN);
            } else if (!Double.isNaN(value)) {
                Unsafe.putDouble(addr, add(Unsafe.getDouble(addr), value));
            }
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final double value = arg.getDouble(record);
        if (!Double.isNaN(value)) {
            final double sum = mapValue.getDouble(valueIndex);
            mapValue.putDouble(valueIndex, add(sum, value));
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
        // a direct DOUBLE column already has the tight loops of computeKeyedBatch() and computeBatch()
        return argColumnIndex < 0 ? 1 : 0;
    }

    @Override
    public int getBatchKernelArgType(int index) {
        return ColumnType.DOUBLE;
    }

    @Override
    public double getDouble(Record rec) {
        final double sum = rec.getDouble(valueIndex);
        return Double.isNaN(sum) ? Double.NaN : sum;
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
        columnTypes.add(ColumnType.DOUBLE);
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
        final double srcSum = srcValue.getDouble(valueIndex);
        if (!isNoValue(srcSum)) {
            final double destSum = destValue.getDouble(valueIndex);
            destValue.putDouble(valueIndex, add(destSum, srcSum));
        }
    }

    @Override
    public void setDouble(MapValue mapValue, double value) {
        mapValue.putDouble(valueIndex, value);
    }

    @Override
    public void setNull(MapValue mapValue) {
        mapValue.putDouble(valueIndex, Double.NaN);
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

    private static double add(double sum, double value) {
        final double result = sum + value;
        if (Double.isNaN(result)) {
            return isNoValue(sum) && !Double.isNaN(value) ? value : INVALID_SUM;
        }
        return result;
    }

    private static boolean isNoValue(double sum) {
        return Double.doubleToRawLongBits(sum) == NO_VALUE_BITS;
    }
}
