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

package io.questdb.griffin.engine.functions.groupby;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByLongList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;

import static io.questdb.std.Numbers.LONG_NULL;

public class PercentileDiscLongGroupByFunction extends LongFunction implements BinaryFunction, GroupByFunction {
    private final Function arg;
    private final GroupByLongList listA;
    private final GroupByLongList listB;
    private final Function percentileFunc;
    private final int percentilePos;
    private int valueIndex;

    public PercentileDiscLongGroupByFunction(@NotNull CairoConfiguration configuration, @NotNull Function arg, @NotNull Function percentileFunc, int percentilePos) {
        this.arg = arg;
        this.percentileFunc = percentileFunc;
        int initialCapacity = 4;
        listA = new GroupByLongList(initialCapacity, LONG_NULL);
        listB = new GroupByLongList(initialCapacity, LONG_NULL);
        this.percentilePos = percentilePos;
    }

    @Override
    public void clear() {
        listA.resetPtr();
        listB.resetPtr();
    }

    @Override
    public void close() {
        Misc.free(arg);
        Misc.free(percentileFunc);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        long value = arg.getLong(record);
        if (value != LONG_NULL) {
            listA.of(0).add(value);
            mapValue.putLong(valueIndex, listA.ptr());
        } else {
            mapValue.putLong(valueIndex, 0);
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final long value = arg.getLong(record);
        if (value != LONG_NULL) {
            listA.of(mapValue.getLong(valueIndex));
            listA.add(value);
            mapValue.putLong(valueIndex, listA.ptr());
        }
    }

    @Override
    public void cursorClosed() {
        arg.cursorClosed();
        percentileFunc.cursorClosed();
    }

    @Override
    public void cursorClosedShared() {
        percentileFunc.cursorClosed();
    }

    @Override
    public Function getLeft() {
        return arg;
    }

    @Override
    public long getLong(Record record) {
        long listPtr = record.getLong(valueIndex);
        if (listPtr <= 0) {
            return LONG_NULL;
        }
        listA.of(listPtr);
        int size = listA.size();
        if (size == 0) {
            return LONG_NULL;
        }

        double percentile = SqlUtil.validatePercentile(percentileFunc.getDouble(record), percentilePos);
        int N = (int) SqlUtil.getPercentileDiscIndex(percentile, size);
        listA.quickSelect(0, size - 1, N);
        return listA.getQuick(N);
    }

    @Override
    public String getName() {
        return "percentile_disc";
    }

    @Override
    public Function getRight() {
        return percentileFunc;
    }

    @Override
    public int getValueIndex() {
        return valueIndex;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext sqlExecutionContext) throws SqlException {
        super.init(symbolTableSource, sqlExecutionContext);
        arg.init(symbolTableSource, sqlExecutionContext);
        percentileFunc.init(symbolTableSource, sqlExecutionContext);
    }

    @Override
    public void initShared(
            GroupByFunction primary,
            SymbolTableSource symbolTableSource,
            SqlExecutionContext executionContext
    ) throws SqlException {
        ((PercentileDiscLongGroupByFunction) primary).percentileFunc.offerStateTo(percentileFunc);
        percentileFunc.init(symbolTableSource, executionContext);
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
    public boolean isRuntimeConstant() {
        return false;
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public void merge(MapValue destValue, MapValue srcValue) {
        final long srcPtr = srcValue.getLong(valueIndex);
        if (srcPtr <= 0) {
            return;
        }

        final long destPtr = destValue.getLong(valueIndex);
        if (destPtr <= 0) {
            destValue.putLong(valueIndex, srcPtr);
            return;
        }

        listA.of(destPtr);
        listB.of(srcPtr);

        final long outPtr = listA.size() > listB.size() ? listA.add(listB) : listB.add(listA);
        destValue.putLong(valueIndex, outPtr);
    }

    @Override
    public void offerStateTo(Function that) {
        if (that instanceof PercentileDiscLongGroupByFunction other) {
            arg.offerStateTo(other.arg);
            percentileFunc.offerStateTo(other.percentileFunc);
        }
    }

    @Override
    public void setAllocator(GroupByAllocator allocator) {
        listA.setAllocator(allocator);
        listB.setAllocator(allocator);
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
        return BinaryFunction.super.supportsParallelism();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("percentile_disc(").val(arg).val(',').val(percentileFunc).val(')');
    }

    @Override
    public void toTop() {
        BinaryFunction.super.toTop();
    }

    @Override
    public void toTopShared() {
        percentileFunc.toTop();
    }
}
