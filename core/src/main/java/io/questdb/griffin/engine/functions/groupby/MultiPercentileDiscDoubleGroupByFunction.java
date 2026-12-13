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
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByDoubleList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;

import static io.questdb.std.Numbers.LONG_NULL;

public class MultiPercentileDiscDoubleGroupByFunction extends ArrayFunction implements BinaryFunction, GroupByFunction {
    protected final Function arg;
    protected final GroupByDoubleList listA;
    protected final GroupByDoubleList listB;
    protected final Function percentileFunc;
    protected final int percentilePos;
    protected DirectArray out;
    protected int valueIndex;
    private int[] indices = new int[0];

    public MultiPercentileDiscDoubleGroupByFunction(@NotNull CairoConfiguration configuration, @NotNull Function arg, @NotNull Function percentileFunc, int percentilePos) {
        this.arg = arg;
        this.percentileFunc = percentileFunc;
        int initialCapacity = 4;
        listA = new GroupByDoubleList(initialCapacity, Double.NaN);
        listB = new GroupByDoubleList(initialCapacity, Double.NaN);
        this.percentilePos = percentilePos;
        this.type = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
    }

    @Override
    public void clear() {
        listA.resetPtr();
        listB.resetPtr();
        if (out != null) {
            out.clear();
        }
    }

    @Override
    public void close() {
        Misc.free(arg);
        Misc.free(percentileFunc);
        Misc.free(out);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        double value = arg.getDouble(record);
        if (Numbers.isFinite(value)) {
            listA.of(0).add(value);
            mapValue.putLong(valueIndex, listA.ptr());
        } else {
            mapValue.putLong(valueIndex, 0);
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final double value = arg.getDouble(record);
        if (Numbers.isFinite(value)) {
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
    public ArrayView getArray(Record record) {
        long listPtr = record.getLong(valueIndex);
        if (listPtr <= 0) {
            if (out == null) {
                out = new DirectArray();
            }
            out.ofNull();
            return out;
        }
        listA.of(listPtr);
        int size = listA.size();
        if (size == 0) {
            if (out == null) {
                out = new DirectArray();
            }
            out.ofNull();
            return out;
        }

        ArrayView percentiles = percentileFunc.getArray(record);
        int percentileCount = SqlUtil.getPercentileCount(percentiles, percentilePos);

        if (out == null) {
            out = new DirectArray();
        }
        out.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
        out.setDimLen(0, percentileCount);
        out.applyShape();

        // Calculate all required indices and validate percentiles
        if (indices.length < percentileCount) {
            indices = new int[percentileCount];
        }
        for (int i = 0; i < percentileCount; i++) {
            double percentile = SqlUtil.getPercentile(percentiles, i, percentilePos);
            indices[i] = (int) SqlUtil.getPercentileDiscIndex(percentile, size);
        }

        Arrays.sort(indices, 0, percentileCount);

        // Use optimized multi-select instead of full sorting - much faster for sparse percentiles
        listA.quickSelectMultiple(0, size - 1, indices, 0, percentileCount);

        // Now retrieve the values (they're already in the correct positions)
        for (int i = 0; i < percentileCount; i++) {
            double percentile = SqlUtil.getPercentile(percentiles, i, percentilePos);
            out.putDouble(i, listA.getQuick((int) SqlUtil.getPercentileDiscIndex(percentile, size)));
        }
        return out;
    }

    @Override
    public Function getLeft() {
        return arg;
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
    public int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_ALL;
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
        ((MultiPercentileDiscDoubleGroupByFunction) primary).percentileFunc.offerStateTo(percentileFunc);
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
        if (that instanceof MultiPercentileDiscDoubleGroupByFunction other) {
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
