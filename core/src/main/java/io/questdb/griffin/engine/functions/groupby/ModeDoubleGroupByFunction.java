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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByLongLongHashMap;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;

import static io.questdb.std.Numbers.LONG_NULL;

public class ModeDoubleGroupByFunction extends DoubleFunction implements UnaryFunction, GroupByFunction {
    private final Function arg;
    private final GroupByLongLongHashMap mapA;
    private final GroupByLongLongHashMap mapB;
    private int valueIndex;

    public ModeDoubleGroupByFunction(@NotNull CairoConfiguration configuration, @NotNull Function arg) {
        this.arg = arg;
        int initialCapacity = 4;
        double loadFactor = configuration.getSqlFastMapLoadFactor();
        mapA = new GroupByLongLongHashMap(initialCapacity, loadFactor, LONG_NULL, LONG_NULL);
        mapB = new GroupByLongLongHashMap(initialCapacity, loadFactor, LONG_NULL, LONG_NULL);
    }

    @Override
    public void clear() {
        mapA.resetPtr();
        mapB.resetPtr();
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        double value = arg.getDouble(record);
        if (!Numbers.isNull(value)) {
            mapA.of(0).inc(toKey(value));
            mapValue.putLong(valueIndex, mapA.ptr());
        } else {
            mapValue.putLong(valueIndex, 0);
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final double value = arg.getDouble(record);
        if (!Numbers.isNull(value)) {
            mapA.of(mapValue.getLong(valueIndex));
            mapA.inc(toKey(value));
            mapValue.putLong(valueIndex, mapA.ptr());
        }
    }

    @Override
    public Function getArg() {
        return arg;
    }

    @Override
    public double getDouble(Record record) {
        long mapPtr = record.getLong(valueIndex);
        if (mapPtr <= 0) {
            return Double.NaN;
        }
        mapA.of(mapPtr);
        double modeKey = Double.NaN;
        long modeCount = -1;

        for (int i = 0, n = mapA.capacity(); i < n; i++) {
            final long key = mapA.keyAt(i);
            if (key != Numbers.LONG_NULL) {
                final long value = mapA.valueAt(i);
                if (value > modeCount) {
                    modeKey = Double.longBitsToDouble(key);
                    modeCount = value;
                }
            }
        }
        return modeKey;
    }

    @Override
    public String getName() {
        return "mode";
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
    public boolean isRestartable() {
        return true;
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public void merge(MapValue destValue, MapValue srcValue) {
        final long srcPtr = srcValue.getLong(valueIndex);
        if (srcPtr <= 0) {
            // src saw only NULLs and adds nothing
            return;
        }
        final long destPtr = destValue.getLong(valueIndex);
        if (destPtr <= 0) {
            // dest saw only NULLs and takes over src's map; the caller discards src after the merge
            destValue.putLong(valueIndex, srcPtr);
            return;
        }
        mapA.of(destPtr);
        mapB.of(srcPtr);
        final long outPtr = mapA.size() > mapB.size() ? mapA.mergeAdd(mapB) : mapB.mergeAdd(mapA);
        destValue.putLong(valueIndex, outPtr);
    }

    @Override
    public void setAllocator(GroupByAllocator allocator) {
        mapA.setAllocator(allocator);
        mapB.setAllocator(allocator);
    }

    @Override
    public void setEmpty(MapValue mapValue) {
        mapValue.putLong(valueIndex, 0L);
    }

    @Override
    public void setNull(MapValue mapValue) {
        mapValue.putLong(valueIndex, LONG_NULL);
    }

    @Override
    public boolean supportsParallelism() {
        return UnaryFunction.super.supportsParallelism();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("mode(").val(arg).val(')');
    }

    @Override
    public void toTop() {
        UnaryFunction.super.toTop();
    }

    // -0.0 has the bit pattern of LONG_NULL, the map's empty-slot marker, which the map skips as
    // a key. It also compares equal to 0.0, so both zeros count under the key of 0.0.
    private static long toKey(double value) {
        return value == 0.0 ? 0L : Double.doubleToRawLongBits(value);
    }
}
