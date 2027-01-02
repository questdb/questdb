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
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByCharSequenceLongHashMap;
import io.questdb.griffin.engine.groupby.GroupByCharSink;
import org.jetbrains.annotations.NotNull;

import static io.questdb.std.Numbers.LONG_NULL;

public class ModeStringGroupByFunction extends StrFunction implements UnaryFunction, GroupByFunction {
    private final Function arg;
    private final GroupByCharSequenceLongHashMap mapA;
    private final GroupByCharSequenceLongHashMap mapB;
    private final GroupByCharSink sinkA = new GroupByCharSink();
    private final GroupByCharSink sinkB = new GroupByCharSink();
    private int valueIndex;

    public ModeStringGroupByFunction(@NotNull CairoConfiguration configuration, @NotNull Function arg) {
        this.arg = arg;
        int initialCapacity = 4;
        double loadFactor = configuration.getSqlFastMapLoadFactor();
        mapA = new GroupByCharSequenceLongHashMap(initialCapacity, loadFactor, LONG_NULL, LONG_NULL);
        mapB = new GroupByCharSequenceLongHashMap(initialCapacity, loadFactor, LONG_NULL, LONG_NULL);
    }

    @Override
    public void clear() {
        mapA.resetPtr();
        mapB.resetPtr();
        sinkA.of(0);
        sinkB.of(0);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        CharSequence val = arg.getStrA(record);
        if (val != null) {
            mapA.of(0).inc(val);
            mapValue.putLong(valueIndex, mapA.ptr());
        } else {
            mapValue.putLong(valueIndex, 0);
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final CharSequence value = arg.getStrA(record);
        if (value != null) {
            mapA.of(mapValue.getLong(valueIndex));
            mapA.inc(value);
            mapValue.putLong(valueIndex, mapA.ptr());
        }
    }

    @Override
    public Function getArg() {
        return arg;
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
    public CharSequence getStrA(Record record) {
        return getStr(record, sinkA);
    }

    @Override
    public CharSequence getStrB(Record record) {
        return getStr(record, sinkB);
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
        sinkA.setAllocator(allocator);
        sinkB.setAllocator(allocator);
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

    CharSequence getStr(Record record, GroupByCharSink sink) {
        long mapPtr = record.getLong(valueIndex);
        if (mapPtr <= 0) {
            return null;
        }
        mapA.of(mapPtr);
        long modeKey = LONG_NULL;
        long modeCount = -1;

        for (int i = 0, n = mapA.capacity(); i < n; i++) {
            final long kPtr = mapA.keyAt(i);
            if (kPtr != LONG_NULL) {
                final long value = mapA.valueAt(i);
                if (value > modeCount) {
                    modeKey = kPtr;
                    modeCount = value;
                }
            }
        }
        // An empty map has no mode. A map exists only once a value is counted; this check
        // keeps any path that builds an empty one from reading a result through the LONG_NULL key.
        if (modeCount < 0) {
            return null;
        }
        sink.of(modeKey);
        return sink;
    }
}
