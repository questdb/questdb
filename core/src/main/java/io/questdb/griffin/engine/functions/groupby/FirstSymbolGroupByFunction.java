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
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class FirstSymbolGroupByFunction extends SymbolFunction implements GroupByFunction, UnaryFunction {
    protected final SymbolFunction arg;
    protected int valueIndex;
    private @Nullable FirstSymbolGroupByFunction primary;
    // A view of its own: first(s) and last(s) would otherwise resolve through the one reader of
    // column s and rebind each other's values inside nullif(first(s), last(s)) and alike.
    private SymbolTable symbolTable;

    public FirstSymbolGroupByFunction(@NotNull SymbolFunction arg) {
        this.arg = arg;
    }

    static @Nullable SymbolTable initSharedSymbolTable(@Nullable SymbolTable current, SymbolFunction source) {
        if (source.isSymbolTableStatic() && SymbolMapReaderImpl.isViewOfSameReader(current, source.getStaticSymbolTable())) {
            return current;
        }
        Misc.freeIfCloseable(current);
        final SymbolTable view = source.newSymbolTable();
        return view != source ? view : null;
    }

    @Override
    public void close() {
        UnaryFunction.super.close();
        symbolTable = Misc.freeIfCloseable(symbolTable);
    }

    @Override
    public void computeFirst(MapValue mapValue, Record record, long rowId) {
        mapValue.putLong(valueIndex, rowId);
        mapValue.putInt(valueIndex + 1, arg.getInt(record));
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
        return resolveArg().getStaticSymbolTable();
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
        if (primary != null) {
            // Shared consumer: primary.arg is already initialized and owns any dynamic symbol
            // dictionary populated during aggregation. Obtain an independent view over it so
            // shared reads never clobber primary flyweights or miss dynamically minted keys.
            symbolTable = initSharedSymbolTable(symbolTable, primary.arg);
            return;
        }
        UnaryFunction.super.init(symbolTableSource, executionContext);
        // A non-static argument never gets a view, so symbolTable stays null for it.
        if (arg.isSymbolTableStatic() && !SymbolMapReaderImpl.isViewOfSameReader(symbolTable, arg.getStaticSymbolTable())) {
            symbolTable = Misc.freeIfCloseable(symbolTable);
            symbolTable = arg.newSymbolTable();
        }
    }

    @Override
    public void initSharedFrom(GroupByFunction primary) {
        this.valueIndex = primary.getValueIndex();
        this.primary = (FirstSymbolGroupByFunction) primary;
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
    public boolean isSymbolTableStatic() {
        return resolveArg().isSymbolTableStatic();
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
        return resolveArg().newSymbolTable();
    }

    @Override
    public void offerStateTo(Function that) {
        if (that instanceof FirstSymbolGroupByFunction other && other.primary != this) {
            // Shared consumer clones never initialize or evaluate their own arg; they resolve
            // keys through primary.arg. Donate only to independent clones such as parallel workers.
            arg.offerStateTo(other.arg);
        }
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
    public boolean isStateSelfContained() {
        return true;
    }

    @Override
    public CharSequence valueBOf(int key) {
        return symbolTable != null ? symbolTable.valueBOf(key) : resolveArg().valueBOf(key);
    }

    @Override
    public CharSequence valueOf(int key) {
        return symbolTable != null ? symbolTable.valueOf(key) : resolveArg().valueOf(key);
    }

    private SymbolFunction resolveArg() {
        return primary != null ? primary.arg : arg;
    }
}
