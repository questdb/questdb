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
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;

public class MaxTimestampGroupByFunction extends TimestampFunction implements GroupByFunction, UnaryFunction {
    private final Function arg;
    private final int argColumnIndex;
    // Set when arg is the designated timestamp column. Page frame data is sorted ASC by the designated
    // timestamp, so the last row of any frame is its maximum and computeBatch can skip the column scan.
    private boolean isDesignated;
    private int valueIndex;

    public MaxTimestampGroupByFunction(@NotNull Function arg, int timestampType) {
        super(timestampType);
        this.arg = arg;
        // The factory derives timestampType from arg.getType(), so this check also
        // filters out non-direct args (e.g., CASTs) that happen to produce timestamps.
        this.argColumnIndex = GroupByUtils.directArgColumnIndex(arg, timestampType);
    }

    @Override
    public void computeBatch(MapValue mapValue, long dataAddr, int rowCount, long startRowId) {
        if (rowCount > 0) {
            // Designated timestamp column has no nulls and is sorted ASC within a frame.
            final long batchMax = isDesignated
                    ? Unsafe.getLong(dataAddr + ((long) (rowCount - 1) << 3))
                    : Vect.maxLong(dataAddr, rowCount);
            final long existing = mapValue.getLong(valueIndex);
            if (batchMax > existing) {
                mapValue.putLong(valueIndex, batchMax);
            }
        }
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        mapValue.putTimestamp(valueIndex, arg.getTimestamp(record));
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
        // LONG_NULL == Long.MIN_VALUE, so Math.max handles every LONG_NULL combination naturally.
        final long valueColumnOffset = mapValue.getOffset(valueIndex);
        // Fast path: arg is a direct timestamp column with data on the current frame.
        // Zero page address means a column top; fall through to the record-based path.
        final long argAddr = argColumnIndex >= 0 ? record.getPageAddress(argColumnIndex) : 0;
        if (argAddr != 0) {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                final long rowIndex = Map.decodeBatchRowIndex(encoded);
                final long value = Unsafe.getLong(argAddr + (rowIndex << 3));
                final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                Unsafe.putLong(addr, Math.max(value, Unsafe.getLong(addr)));
            }
        } else {
            for (long i = 0; i < rowCount; i++) {
                final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                record.setRowIndex(Map.decodeBatchRowIndex(encoded));
                final long value = arg.getTimestamp(record);
                final long addr = baseValueAddr + Map.decodeBatchOffset(encoded) + valueColumnOffset;
                Unsafe.putLong(addr, Math.max(value, Unsafe.getLong(addr)));
            }
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        mapValue.maxLong(valueIndex, arg.getTimestamp(record));
    }

    @Override
    public Function getArg() {
        return arg;
    }

    @Override
    public String getName() {
        return isDesignated ? "max_designated" : "max";
    }

    @Override
    public long getTimestamp(Record rec) {
        return rec.getTimestamp(valueIndex);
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
        columnTypes.add(timestampType);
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
        long srcMax = srcValue.getLong(valueIndex);
        long destMax = destValue.getLong(valueIndex);
        if (srcMax > destMax) {
            destValue.putLong(valueIndex, srcMax);
        }
    }

    public void setDesignated(boolean isDesignated) {
        this.isDesignated = isDesignated;
    }

    @Override
    public void setNull(MapValue mapValue) {
        mapValue.putTimestamp(valueIndex, Numbers.LONG_NULL);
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
