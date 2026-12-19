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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByLongLongHashMap;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

import static io.questdb.std.Numbers.LONG_NULL;

public class ModeSymbolGroupByFunction extends SymbolFunction implements UnaryFunction, GroupByFunction {
    private final SymbolFunction arg;
    private final GroupByLongLongHashMap mapA;
    private final GroupByLongLongHashMap mapB;
    private final NullIncludingSymbolTable.Slot staticSymbolTable = new NullIncludingSymbolTable.Slot();
    // The argument that minted the keys: this function's own, or the primary's for a shared instance, see initSharedFrom().
    private SymbolFunction effectiveArg;
    private @Nullable SymbolTable symbolTable;
    private @Nullable SymbolTable symbolTableOwner;
    private int valueIndex;

    public ModeSymbolGroupByFunction(@NotNull CairoConfiguration configuration, @NotNull SymbolFunction arg) {
        this.arg = arg;
        this.effectiveArg = arg;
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
    public void close() {
        final SymbolTable prev = symbolTable;
        symbolTable = null;
        symbolTableOwner = null;
        staticSymbolTable.clear();
        Throwable failure = Misc.freeBestEffort(null, arg);
        if (prev instanceof Closeable closeable) {
            failure = Misc.freeBestEffort(failure, closeable);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        long value = arg.getInt(record);
        if (value != SymbolTable.VALUE_IS_NULL) {
            mapA.of(0).inc(value);
            mapValue.putLong(valueIndex, mapA.ptr());
        } else {
            mapValue.putLong(valueIndex, 0);
        }
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        final long value = arg.getInt(record);
        if (value != SymbolTable.VALUE_IS_NULL) {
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
    public int getInt(Record record) {
        long mapPtr = record.getLong(valueIndex);
        if (mapPtr <= 0) {
            return SymbolTable.VALUE_IS_NULL;
        }
        mapA.of(mapPtr);
        long modeKey = LONG_NULL;
        long modeCount = -1;

        for (int i = 0, n = mapA.capacity(); i < n; i++) {
            final long key = mapA.keyAt(i);
            if (key != LONG_NULL) {
                final long value = mapA.valueAt(i);
                if (value > modeCount) {
                    modeKey = key;
                    modeCount = value;
                }
            }
        }
        // An empty map has no mode. A map exists only once a value is counted; this check
        // keeps any path that builds an empty one from returning key 0, a real symbol, for it.
        return modeCount < 0 ? SymbolTable.VALUE_IS_NULL : (int) modeKey;
    }

    @Override
    public String getName() {
        return "mode";
    }

    @TestOnly
    public @Nullable SymbolTable getOwnSymbolTable() {
        return symbolTable;
    }

    @Override
    public int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_ALL;
    }

    @Override
    public @Nullable StaticSymbolTable getStaticSymbolTable() {
        // Empty windows, empty aggregates and SAMPLE BY FILL(NULL) synthesize NULL even when the source has none.
        return staticSymbolTable.getOrWrap(effectiveArg.getStaticSymbolTable());
    }

    @Override
    public CharSequence getSymbol(Record rec) {
        return valueOf(getInt(rec));
    }

    @Override
    public CharSequence getSymbolB(Record rec) {
        return valueBOf(getInt(rec));
    }

    @Override
    public int getValueIndex() {
        return valueIndex;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        arg.init(symbolTableSource, executionContext);
    }

    @Override
    public void initShared(
            GroupByFunction primary,
            SymbolTableSource symbolTableSource,
            SqlExecutionContext executionContext
    ) {
        if (FirstSymbolGroupByFunction.isReusableSharedSymbolTable(symbolTable, symbolTableOwner, effectiveArg)) {
            return;
        }
        final SymbolTable prev = symbolTable;
        symbolTable = null;
        symbolTableOwner = null;
        Misc.freeIfCloseable(prev);
        final SymbolTable view = effectiveArg.newSymbolTable();
        final SymbolTable owner = FirstSymbolGroupByFunction.sharedSymbolTableOwner(effectiveArg);
        if (view != null && view != effectiveArg && view != owner) {
            symbolTable = view;
            symbolTableOwner = owner;
        }
    }

    @Override
    public void initSharedFrom(GroupByFunction primary) {
        this.valueIndex = primary.getValueIndex();
        this.effectiveArg = ((ModeSymbolGroupByFunction) primary).arg;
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
    public boolean isSymbolTableStatic() {
        return effectiveArg.isSymbolTableStatic();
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
    public @Nullable SymbolTable newSymbolTable() {
        // Delegate, the way valueOf() below does - the values are the argument's, not this
        // function's. Returning "this" handed the caller something it can free, and freeing it
        // closed the argument this function is still reading through.
        final SymbolTable table = effectiveArg.newSymbolTable();
        return effectiveArg.isSymbolTableStatic() ? NullIncludingSymbolTable.wrapOwned(table, false) : table;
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
    public boolean supportsKeyValueAccess() {
        // The key is already materialised in the aggregation map, so getInt() is a plain map read
        // and valueOf() resolves it through the aggregated argument - neither touches the row's
        // text. A key consumer such as QWP egress should encode each distinct value once.
        return true;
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
    public CharSequence valueBOf(int key) {
        return symbolTable != null ? symbolTable.valueBOf(key) : effectiveArg.valueBOf(key);
    }

    @Override
    public CharSequence valueOf(int key) {
        return symbolTable != null ? symbolTable.valueOf(key) : effectiveArg.valueOf(key);
    }

    SymbolFunction getEffectiveArg() {
        return effectiveArg;
    }
}
