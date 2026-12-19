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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByCharSink;
import io.questdb.std.ObjList;

class StringAggGroupByFunction extends StrFunction implements UnaryFunction, GroupByFunction {
    // A cleared function keeps up to this many sinks for the next execution.
    private static final int LIST_CLEAR_THRESHOLD = 64;
    private final Function arg;
    private final char delimiter;
    private final int functionPosition;
    private final int maxBytes;
    private ObjList<GroupByCharSink> sinks = new ObjList<>();
    private GroupByAllocator allocator;
    private boolean isShared;
    private int sinkIndex = 0;
    private long touchedMemorySize;
    private int valueIndex;

    public StringAggGroupByFunction(Function arg, int functionPosition, char delimiter, int maxBytes) {
        this.arg = arg;
        this.delimiter = delimiter;
        this.maxBytes = maxBytes;
        this.functionPosition = functionPosition;
    }

    @Override
    public void clear() {
        if (!isShared) {
            sinks.setPos(Math.min(sinks.size(), LIST_CLEAR_THRESHOLD));
            for (int i = 0, n = sinks.size(); i < n; i++) {
                sinks.getQuick(i).of(0);
            }
            sinkIndex = 0;
            touchedMemorySize = 0;
        }
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        final GroupByCharSink sink;
        if (sinks.size() <= sinkIndex) {
            sink = new GroupByCharSink();
            sink.setAllocator(allocator);
            sinks.extendAndSet(sinkIndex, sink);
        } else {
            sink = sinks.getQuick(sinkIndex);
            sink.clear();
        }

        final CharSequence str = arg.getStrA(record);
        if (str != null) {
            sink.put(str);
            mapValue.putBool(valueIndex + 1, false);
        } else {
            mapValue.putBool(valueIndex + 1, true);
        }
        mapValue.putInt(valueIndex, sinkIndex++);
        touchedMemorySize += (long) sink.length() * Character.BYTES;
        assertTouchedMemoryCompliance();
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final GroupByCharSink sink = sinks.getQuick(mapValue.getInt(valueIndex));
        final CharSequence str = arg.getStrA(record);
        if (str != null) {
            final int length = sink.length();
            final boolean nullValue = mapValue.getBool(valueIndex + 1);
            if (!nullValue) {
                sink.putAscii(delimiter);
            }
            sink.put(str);
            mapValue.putBool(valueIndex + 1, false);
            touchedMemorySize += (long) (sink.length() - length) * Character.BYTES;
            assertTouchedMemoryCompliance();
        }
    }

    private void assertTouchedMemoryCompliance() {
        if (touchedMemorySize > maxBytes) {
            throw CairoException.nonCritical().position(functionPosition)
                    .put("string_agg() result exceeds max size of ").put(maxBytes).put(" bytes");
        }
    }

    @Override
    public Function getArg() {
        return arg;
    }

    @Override
    public CharSequence getStrA(Record rec) {
        final boolean nullValue = rec.getBool(valueIndex + 1);
        if (nullValue) {
            return null;
        }
        return sinks.getQuick(rec.getInt(valueIndex));
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return getStrA(rec);
    }

    @Override
    public int getValueIndex() {
        return valueIndex;
    }

    @Override
    public void initSharedFrom(GroupByFunction primary) {
        this.valueIndex = primary.getValueIndex();
        this.sinks = ((StringAggGroupByFunction) primary).sinks;
        this.isShared = true;
    }

    @Override
    public void initValueIndex(int valueIndex) {
        this.valueIndex = valueIndex;
    }

    @Override
    public void initValueTypes(ArrayColumnTypes columnTypes) {
        this.valueIndex = columnTypes.getColumnCount();
        columnTypes.add(ColumnType.INT); // sink index
        columnTypes.add(ColumnType.BOOLEAN); // null flag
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
    public boolean isScalar() {
        return false;
    }

    @Override
    public void recomputeFirst(MapValue mapValue, Record record, long rowId) {
        final int index = mapValue.getInt(valueIndex);
        if (index < 0) {
            computeFirst(mapValue, record, rowId);
            return;
        }
        sinks.getQuick(index).clear();
        mapValue.putBool(valueIndex + 1, true);
        computeNext(mapValue, record, rowId);
    }

    @Override
    public void reusePoolFrom(int slot) {
        sinkIndex = slot;
    }

    @Override
    public void setAllocator(GroupByAllocator allocator) {
        this.allocator = allocator;
        for (int i = 0, n = sinks.size(); i < n; i++) {
            sinks.getQuick(i).setAllocator(allocator);
        }
    }

    @Override
    public void setNull(MapValue mapValue) {
        mapValue.putInt(valueIndex, -1);
        mapValue.putBool(valueIndex + 1, true);
    }

    @Override
    public boolean supportsParallelism() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("string_agg(").val(arg).val(',').val(delimiter).val(')');
    }

    @Override
    public void toTop() {
        UnaryFunction.super.toTop();
        reusePoolFrom(0);
    }
}
