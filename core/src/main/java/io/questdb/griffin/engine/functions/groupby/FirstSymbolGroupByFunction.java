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
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.cast.CastToSymbolTable;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.memoization.SymbolFunctionMemoizer;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

public class FirstSymbolGroupByFunction extends SymbolFunction implements GroupByFunction, UnaryFunction {
    protected final SymbolFunction arg;
    private final NullIncludingSymbolTable.Slot staticSymbolTable = new NullIncludingSymbolTable.Slot();
    protected int valueIndex;
    // The argument that minted the keys: this function's own, or the primary's for a shared instance, see initSharedFrom().
    private SymbolFunction effectiveArg;
    // A view of its own: first(s) and last(s) would otherwise resolve through the one reader of
    // column s and rebind each other's values inside nullif(first(s), last(s)) and alike.
    private @Nullable SymbolTable symbolTable;
    private @Nullable SymbolTable symbolTableOwner;

    public FirstSymbolGroupByFunction(@NotNull SymbolFunction arg) {
        this.arg = arg;
        this.effectiveArg = arg;
    }

    static boolean isReusableSharedSymbolTable(
            @Nullable SymbolTable current,
            @Nullable SymbolTable currentOwner,
            SymbolFunction source
    ) {
        if (current == null) {
            return false;
        }
        if (source.isSymbolTableStatic()) {
            return SymbolMapReaderImpl.isViewOfSameReader(current, source.getStaticSymbolTable());
        }
        return current instanceof CastToSymbolTable
                && currentOwner != null
                && currentOwner == sharedSymbolTableOwner(source);
    }

    static @Nullable SymbolTable sharedSymbolTableOwner(SymbolFunction source) {
        SymbolTable owner = source;
        for (; ; ) {
            if (owner instanceof SymbolColumn sc) {
                owner = sc.getSourceSymbolTable();
            } else if (owner instanceof MapSymbolColumn msc) {
                owner = msc.getSourceSymbolTable();
            } else if (owner instanceof FirstSymbolGroupByFunction f) {
                owner = f.effectiveArg;
            } else if (owner instanceof ModeSymbolGroupByFunction m) {
                owner = m.getEffectiveArg();
            } else if (owner instanceof SymbolFunctionMemoizer memo) {
                owner = memo.getArg() instanceof SymbolTable st ? st : null;
            } else {
                return owner;
            }
        }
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
        mapValue.putInt(valueIndex + 1, arg.getInt(record));
        mapValue.putLong(valueIndex, rowId);
    }

    @Override
    public void computeNext(MapValue mapValue, Record record, long rowId) {
        if (rowId < mapValue.getLong(valueIndex)) {
            computeFirst(mapValue, record, rowId);
        }
    }

    @Override
    public Function getArg() {
        return this.arg;
    }

    @Override
    public int getInt(Record rec) {
        return rec.getInt(valueIndex + 1);
    }

    @Override
    public String getName() {
        return "first";
    }

    /**
     * Returns the view that this function resolves its values through, or null when it resolves them
     * through its argument.
     */
    @TestOnly
    public @Nullable SymbolTable getOwnSymbolTable() {
        return symbolTable;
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
        UnaryFunction.super.init(symbolTableSource, executionContext);
        // A non-static argument never gets a view, so symbolTable stays null for it.
        if (arg.isSymbolTableStatic() && !SymbolMapReaderImpl.isViewOfSameReader(symbolTable, arg.getStaticSymbolTable())) {
            final SymbolTable prev = symbolTable;
            symbolTable = null;
            Misc.freeIfCloseable(prev);
            symbolTable = arg.newSymbolTable();
        }
    }

    @Override
    public void initShared(
            GroupByFunction primary,
            SymbolTableSource symbolTableSource,
            SqlExecutionContext executionContext
    ) {
        // The owner already initialized effectiveArg and populated any dynamic symbol dictionary
        // during aggregation. Reuse or obtain an independent view so shared reads never clobber
        // primary flyweights or miss dynamically minted keys.
        if (isReusableSharedSymbolTable(symbolTable, symbolTableOwner, effectiveArg)) {
            return;
        }
        final SymbolTable prev = symbolTable;
        symbolTable = null;
        symbolTableOwner = null;
        Misc.freeIfCloseable(prev);
        final SymbolTable view = effectiveArg.newSymbolTable();
        final SymbolTable owner = sharedSymbolTableOwner(effectiveArg);
        if (view != null && view != effectiveArg && view != owner) {
            symbolTable = view;
            symbolTableOwner = owner;
        }
    }

    @Override
    public void initSharedFrom(GroupByFunction primary) {
        this.valueIndex = primary.getValueIndex();
        this.effectiveArg = ((FirstSymbolGroupByFunction) primary).arg;
    }

    @Override
    public void initValueIndex(int valueIndex) {
        this.valueIndex = valueIndex;
    }

    @Override
    public void initValueTypes(ArrayColumnTypes columnTypes) {
        this.valueIndex = columnTypes.getColumnCount();
        columnTypes.add(ColumnType.LONG); // row id
        columnTypes.add(ColumnType.INT);  // value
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
    public boolean isStateSelfContained() {
        return true;
    }

    @Override
    public boolean isSymbolTableStatic() {
        return effectiveArg.isSymbolTableStatic();
    }

    @Override
    public boolean isThreadSafe() {
        return UnaryFunction.super.isThreadSafe();
    }

    @Override
    public void merge(MapValue destValue, MapValue srcValue) {
        long srcRowId = srcValue.getLong(valueIndex);
        long destRowId = destValue.getLong(valueIndex);
        if (srcRowId != Numbers.LONG_NULL && (srcRowId < destRowId || destRowId == Numbers.LONG_NULL)) {
            destValue.putLong(valueIndex, srcRowId);
            destValue.putInt(valueIndex + 1, srcValue.getInt(valueIndex + 1));
        }
    }

    @Override
    public @Nullable SymbolTable newSymbolTable() {
        // this implementation does not have its own symbol table
        // it fully relies on the argument
        final SymbolTable table = effectiveArg.newSymbolTable();
        return effectiveArg.isSymbolTableStatic() ? NullIncludingSymbolTable.wrapOwned(table, false) : table;
    }

    @Override
    public void setNull(MapValue mapValue) {
        mapValue.putLong(valueIndex, Numbers.LONG_NULL);
        mapValue.putInt(valueIndex + 1, SymbolTable.VALUE_IS_NULL);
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
    public CharSequence valueBOf(int key) {
        return symbolTable != null ? symbolTable.valueBOf(key) : effectiveArg.valueBOf(key);
    }

    @Override
    public CharSequence valueOf(int key) {
        return symbolTable != null ? symbolTable.valueOf(key) : effectiveArg.valueOf(key);
    }
}
