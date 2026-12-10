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

package io.questdb.griffin.engine;

import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Wraps a {@link StaticSymbolTable} so {@link #containsNullValue()} always returns {@code true}.
 * <p>
 * Operators that inject {@link SymbolTable#VALUE_IS_NULL} on top of a static symbol column whose
 * underlying dictionary has never stored a NULL (outer joins on their nullable side, {@code lag()}
 * / {@code lead()} for missing neighbors) expose this wrapper so downstream consumers that gate
 * NULL-key matching on {@link StaticSymbolTable#containsNullValue()} (such as fast WINDOW JOIN and
 * ASOF/LT symbol join-key mappings) do not drop NULL matches.
 */
public final class NullIncludingSymbolTable implements StaticSymbolTable, QuietCloseable {
    private final boolean isOwned;
    private StaticSymbolTable delegate;
    private SymbolTable valueTable;

    public NullIncludingSymbolTable(@NotNull StaticSymbolTable delegate, boolean isOwned) {
        this(delegate, delegate, isOwned);
    }

    public NullIncludingSymbolTable(@NotNull StaticSymbolTable delegate, @NotNull SymbolTable valueTable, boolean isOwned) {
        this.delegate = delegate;
        this.valueTable = valueTable;
        this.isOwned = isOwned;
    }

    /**
     * Returns a borrowed {@link SymbolTable} that reports {@code containsNullValue() == true}
     * whenever {@code table} carries a static symbol table whose own flag is {@code false}.
     * Keeps the wrapper at {@code cacheIndex} stable while both its static delegate and value
     * table remain the same instances, and replaces it when either changes so identity-keyed
     * dictionary caches notice reader replacements (such as after {@code TRUNCATE}).
     */
    public static @Nullable SymbolTable wrap(
            @NotNull ObjList<NullIncludingSymbolTable> cache,
            int cacheIndex,
            @Nullable SymbolTable table
    ) {
        final StaticSymbolTable staticTable = extractStaticSymbolTable(table);
        if (staticTable == null || staticTable.containsNullValue()) {
            if (cacheIndex < cache.size()) {
                cache.setQuick(cacheIndex, null);
            }
            return table;
        }
        NullIncludingSymbolTable wrapper = cache.getQuiet(cacheIndex);
        if (wrapper == null || wrapper.delegate != staticTable || wrapper.valueTable != table) {
            wrapper = new NullIncludingSymbolTable(staticTable, table, false);
            cache.extendAndSet(cacheIndex, wrapper);
        }
        return wrapper;
    }

    /**
     * Wraps a cloned table from {@code newSymbolTable()} so {@link #close()} frees it.
     */
    public static @Nullable SymbolTable wrapOwned(@Nullable SymbolTable table) {
        final StaticSymbolTable staticTable = extractStaticSymbolTable(table);
        if (staticTable == null || staticTable.containsNullValue()) {
            return table;
        }
        return new NullIncludingSymbolTable(staticTable, table, true);
    }

    @Override
    public void close() {
        if (isOwned) {
            valueTable = Misc.freeIfCloseable(valueTable);
            delegate = null;
        }
    }

    @Override
    public boolean containsNullValue() {
        return true;
    }

    public StaticSymbolTable getDelegate() {
        return delegate;
    }

    @Override
    public int getSymbolCount() {
        return delegate.getSymbolCount();
    }

    @Override
    public long getSymbolTableGeneration() {
        return delegate.getSymbolTableGeneration();
    }

    public @Nullable SymbolTable getValueTable() {
        return valueTable;
    }

    @Override
    public int keyOf(CharSequence value) {
        return delegate.keyOf(value);
    }

    @Override
    public int keyOf(CharSequence value, int cachedKey) {
        return delegate.keyOf(value, cachedKey);
    }

    @Override
    public boolean supportsKeyValueAccess() {
        return delegate.supportsKeyValueAccess();
    }

    @Override
    public CharSequence valueBOf(int key) {
        return valueTable.valueBOf(key);
    }

    @Override
    public CharSequence valueOf(int key) {
        return valueTable.valueOf(key);
    }

    @Override
    public CharSequence valueOfOnce(int key) {
        return valueTable.valueOfOnce(key);
    }

    private static @Nullable StaticSymbolTable extractStaticSymbolTable(@Nullable SymbolTable table) {
        if (table instanceof StaticSymbolTable st) {
            return st;
        }
        if (table instanceof SymbolFunction sf) {
            return sf.getStaticSymbolTable();
        }
        return null;
    }
}
