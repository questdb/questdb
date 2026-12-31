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

package io.questdb.cairo.sql;

import io.questdb.cairo.SymbolMapReader;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Decorates a {@link StaticSymbolTable} to report {@link #containsNullValue()} as {@code true}
 * for operators and functions that can synthesize {@link SymbolTable#VALUE_IS_NULL}, such as
 * {@code lag}/{@code lead}, symbol aggregates over empty windows, outer/temporal joins, or
 * {@code SAMPLE BY ... FILL}.
 */
public final class NullIncludingSymbolTable implements StaticSymbolTable, QuietCloseable {
    private final StaticSymbolTable delegate;
    private final boolean isOwned;
    private final boolean isPassThrough;
    private final SymbolTable source;

    public NullIncludingSymbolTable(StaticSymbolTable delegate, boolean isOwned) {
        this(delegate, delegate, isOwned, false);
    }

    public NullIncludingSymbolTable(StaticSymbolTable delegate, boolean isOwned, boolean isPassThrough) {
        this(delegate, delegate, isOwned, isPassThrough);
    }

    private NullIncludingSymbolTable(StaticSymbolTable delegate, SymbolTable source, boolean isOwned, boolean isPassThrough) {
        this.delegate = delegate;
        this.source = source;
        this.isOwned = isOwned;
        this.isPassThrough = isPassThrough;
    }

    /**
     * Returns a borrowed symbol table that reports {@link StaticSymbolTable#containsNullValue()} as
     * {@code true}, caching the wrapper in {@code cache} at {@code columnIndex} to avoid per-call
     * allocations. Preserves {@link SymbolTable#getBackingSymbolMapReader()} only when the input
     * symbol table itself exposes a backing reader.
     */
    public static @Nullable SymbolTable wrapBorrowed(
            @Nullable SymbolTable symbolTable,
            int columnIndex,
            ObjList<NullIncludingSymbolTable> cache
    ) {
        final NullIncludingSymbolTable wrapped = cache.getQuiet(columnIndex);
        if (wrapped != null && wrapped.source == symbolTable) {
            return wrapped;
        }
        return wrapBorrowedSlow(symbolTable, columnIndex, cache);
    }

    private static @Nullable SymbolTable wrapBorrowedSlow(
            @Nullable SymbolTable symbolTable,
            int columnIndex,
            ObjList<NullIncludingSymbolTable> cache
    ) {
        if (symbolTable == null) {
            return null;
        }
        final StaticSymbolTable staticTable = symbolTable.getStaticSymbolTable();
        if (staticTable == null || staticTable.containsNullValue()) {
            return symbolTable;
        }
        final boolean isPassThrough = symbolTable.getBackingSymbolMapReader() != null;
        final NullIncludingSymbolTable wrapped = new NullIncludingSymbolTable(staticTable, symbolTable, false, isPassThrough);
        cache.extendAndSet(columnIndex, wrapped);
        return wrapped;
    }

    /**
     * Wraps an owned {@link StaticSymbolTable} returned from {@code newSymbolTable()} when it does
     * not already report {@link StaticSymbolTable#containsNullValue()}, preserving pass-through
     * status from {@code symbolTable}. Non-{@link StaticSymbolTable} instances (such as closeable
     * {@code SymbolFunction}s) are returned as-is so ownership is never dropped.
     */
    public static @Nullable SymbolTable wrapOwned(@Nullable SymbolTable symbolTable) {
        return wrapOwned(symbolTable, symbolTable != null && symbolTable.getBackingSymbolMapReader() != null);
    }

    /**
     * Wraps an owned {@link StaticSymbolTable} returned from {@code newSymbolTable()} when it does
     * not already report {@link StaticSymbolTable#containsNullValue()}, using the explicit
     * {@code isPassThrough} flag. Non-{@link StaticSymbolTable} instances are returned as-is so
     * ownership is never dropped.
     */
    public static @Nullable SymbolTable wrapOwned(@Nullable SymbolTable symbolTable, boolean isPassThrough) {
        if (symbolTable instanceof StaticSymbolTable staticTable && !staticTable.containsNullValue()) {
            return new NullIncludingSymbolTable(staticTable, true, isPassThrough);
        }
        return symbolTable;
    }

    @Override
    public void close() {
        if (isOwned) {
            Misc.freeIfCloseable(delegate);
        }
    }

    @Override
    public boolean containsNullValue() {
        return true;
    }

    @Override
    public @Nullable SymbolMapReader getBackingSymbolMapReader() {
        return isPassThrough ? delegate.getBackingSymbolMapReader() : null;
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

    @Override
    public int keyOf(CharSequence value) {
        return delegate.keyOf(value);
    }

    @Override
    public int keyOf(CharSequence value, int cachedKey) {
        return delegate.keyOf(value, cachedKey);
    }

    @Override
    public CharSequence valueBOf(int key) {
        return delegate.valueBOf(key);
    }

    @Override
    public CharSequence valueOf(int key) {
        return delegate.valueOf(key);
    }

    @Override
    public CharSequence valueOfOnce(int key) {
        return delegate.valueOfOnce(key);
    }

    /**
     * Single-column cache slot for non-pass-through computed functions (aggregates, window
     * functions) that borrow a {@link StaticSymbolTable} and wrap it when it lacks NULL.
     */
    public static final class Slot {
        private NullIncludingSymbolTable cached;

        public void clear() {
            cached = null;
        }

        public @Nullable StaticSymbolTable getOrWrap(@Nullable StaticSymbolTable table) {
            if (table == null || table.containsNullValue()) {
                return table;
            }
            if (cached == null || cached.delegate != table) {
                cached = new NullIncludingSymbolTable(table, false, false);
            }
            return cached;
        }
    }
}
