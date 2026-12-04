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
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByBatchKernels;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;

public class SumIntGroupByFunction extends LongFunction implements GroupByFunction, UnaryFunction {
    private final Function arg;
    private final int argColumnIndex;
    private int valueIndex;

    public SumIntGroupByFunction(@NotNull Function arg) {
        this.arg = arg;
        this.argColumnIndex = GroupByUtils.directArgColumnIndex(arg, ColumnType.INT);
    }

    @Override
    public void computeBatch(MapValue mapValue, long dataAddr, int rowCount, long startRowId) {
        if (rowCount > 0) {
            final long batchSum = Vect.sumInt(dataAddr, rowCount);
            if (batchSum != Numbers.LONG_NULL) {
                final long existing = mapValue.getLong(valueIndex);
                if (existing != Numbers.LONG_NULL) {
                    mapValue.putLong(valueIndex, existing + batchSum);
                } else {
                    mapValue.putLong(valueIndex, batchSum);
                }
            }
        }
    }

    @Override
    public void computeBatchKernel(MapValue mapValue, int rowCount, GroupByBatchKernels.Args args) {
        // computeNext() per row, with the value held in a local
        final long valuesAddr = args.address(0);
        long sum = mapValue.getLong(valueIndex);
        for (int i = 0; i < rowCount; i++) {
            final int value = Unsafe.getInt(valuesAddr + ((long) i << 2));
            if (value != Numbers.INT_NULL) {
                sum = sum != Numbers.LONG_NULL ? sum + value : value;
            }
        }
        mapValue.putLong(valueIndex, sum);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        final int value = arg.getInt(record);
        if (value != Numbers.INT_NULL) {
            mapValue.putLong(valueIndex, value);
        } else {
            mapValue.putLong(valueIndex, Numbers.LONG_NULL);
        }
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
        // Fast path: arg is a direct int column with data on the current frame.
        // Zero page address means a column top; fall through to the record-based path.
        final long argAddr = argColumnIndex >= 0 ? record.getPageAddress(argColumnIndex) : 0;
        if (argAddr != 0) {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                final long rowIndex = Map.decodeBatchRowIndex(encoded);
                final int value = Unsafe.getInt(argAddr + (rowIndex << 2));
                if (value != Numbers.INT_NULL) {
                    final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                    final long current = Unsafe.getLong(addr);
                    Unsafe.putLong(addr, current != Numbers.LONG_NULL ? current + value : value);
                }
            }
        } else {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                record.setRowIndex(Map.decodeBatchRowIndex(encoded));
                final int value = arg.getInt(record);
                if (value != Numbers.INT_NULL) {
                    final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                    final long current = Unsafe.getLong(addr);
                    Unsafe.putLong(addr, current != Numbers.LONG_NULL ? current + value : value);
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
            final int value = Unsafe.getInt(valuesAddr + ((long) i << 2));
            if (Map.isNewBatchEntry(encoded)) {
                Unsafe.putLong(addr, value != Numbers.INT_NULL ? value : Numbers.LONG_NULL);
            } else if (value != Numbers.INT_NULL) {
                final long sum = Unsafe.getLong(addr);
                Unsafe.putLong(addr, sum != Numbers.LONG_NULL ? sum + value : value);
            }
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final int value = arg.getInt(record);
        if (value != Numbers.INT_NULL) {
            final long sum = mapValue.getLong(valueIndex);
            if (sum != Numbers.LONG_NULL) {
                mapValue.putLong(valueIndex, sum + value);
            } else {
                mapValue.putLong(valueIndex, value);
            }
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
        // a direct INT column already has the tight loops of computeKeyedBatch() and computeBatch()
        return argColumnIndex < 0 ? 1 : 0;
    }

    @Override
    public int getBatchKernelArgType(int index) {
        return ColumnType.INT;
    }

    @Override
    public int getComputeBatchArgType() {
        return ColumnType.INT;
    }

    @Override
    public long getLong(Record rec) {
        return rec.getLong(valueIndex);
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
        columnTypes.add(ColumnType.LONG);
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
        final long srcSum = srcValue.getLong(valueIndex);
        if (srcSum != Numbers.LONG_NULL) {
            final long destSum = destValue.getLong(valueIndex);
            if (destSum != Numbers.LONG_NULL) {
                destValue.putLong(valueIndex, destSum + srcSum);
            } else {
                destValue.putLong(valueIndex, srcSum);
            }
        }
    }

    @Override
    public void setLong(MapValue mapValue, long value) {
        mapValue.putLong(valueIndex, value);
    }

    @Override
    public void setNull(MapValue mapValue) {
        mapValue.putLong(valueIndex, Numbers.LONG_NULL);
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
}
