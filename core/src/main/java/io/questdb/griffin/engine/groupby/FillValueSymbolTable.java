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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Decorates a {@link SymbolTable} for a {@code SAMPLE BY ... FILL('literal')} {@code SYMBOL} column
 * so that {@link #FILL_KEY} ({@code 0}) resolves to the fill literal while every other key {@code k}
 * maps to underlying key {@code k - 1}. Does not implement {@link io.questdb.cairo.sql.StaticSymbolTable}.
 */
public final class FillValueSymbolTable implements SymbolTable, QuietCloseable {
    public static final int FILL_KEY = 0;
    public static final int SHIFT_DYNAMIC = -3;
    public static final int SHIFT_STATIC = SymbolTable.VALUE_NOT_FOUND;
    private final SymbolTable delegate;
    private final CharSequence fillValue;
    private final boolean isOwned;

    private FillValueSymbolTable(SymbolTable delegate, CharSequence fillValue, boolean isOwned) {
        this.delegate = delegate;
        this.fillValue = fillValue;
        this.isOwned = isOwned;
    }

    public static boolean isFillConstant(@Nullable Function function) {
        return function instanceof FillSymbolConstant;
    }

    public static SymbolConstant newFillConstant(@Nullable CharSequence value) {
        return value == null ? SymbolConstant.NULL : new FillSymbolConstant(value);
    }

    static boolean isShifted(int resolvedKey) {
        return resolvedKey <= SHIFT_STATIC;
    }

    static int mapDataKey(
            int rawKey,
            int resolvedKey,
            @Nullable SymbolTable symbolTable,
            @Nullable CharSequence fillValue
    ) {
        if (rawKey == SymbolTable.VALUE_IS_NULL || !isShifted(resolvedKey)) {
            return rawKey;
        }
        if (resolvedKey == SHIFT_DYNAMIC
                && fillValue != null
                && symbolTable != null
                && Chars.equalsNc(fillValue, symbolTable.valueBOf(rawKey))) {
            return FILL_KEY;
        }
        return rawKey + 1;
    }

    /**
     * Resolves an existing key for {@code fillValue} in {@code symbolTable} when it exposes a
     * {@link StaticSymbolTable}, {@link #SHIFT_STATIC} when the static table does not contain
     * {@code fillValue}, or {@link #SHIFT_DYNAMIC} when {@code symbolTable} is non-static and
     * data rows may match {@code fillValue} by text.
     */
    static int resolveFillKey(@Nullable SymbolTable symbolTable, @Nullable CharSequence fillValue) {
        if (fillValue != null && symbolTable != null) {
            final StaticSymbolTable staticTable = symbolTable.getStaticSymbolTable();
            if (staticTable != null) {
                final int existingKey = staticTable.keyOf(fillValue);
                return existingKey >= 0 ? existingKey : SHIFT_STATIC;
            }
        }
        return SHIFT_DYNAMIC;
    }

    static @Nullable SymbolTable wrapBorrowed(
            @Nullable SymbolTable symbolTable,
            CharSequence fillValue,
            int columnIndex,
            ObjList<FillValueSymbolTable> cache
    ) {
        if (symbolTable == null) {
            return null;
        }
        FillValueSymbolTable wrapped = cache.getQuiet(columnIndex);
        if (wrapped == null || wrapped.delegate != symbolTable || wrapped.fillValue != fillValue) {
            wrapped = new FillValueSymbolTable(symbolTable, fillValue, false);
            cache.extendAndSet(columnIndex, wrapped);
        }
        return wrapped;
    }

    static @Nullable SymbolTable wrapOwned(@Nullable SymbolTable symbolTable, CharSequence fillValue) {
        return symbolTable != null ? new FillValueSymbolTable(symbolTable, fillValue, true) : null;
    }

    @Override
    public void close() {
        if (isOwned) {
            Misc.freeIfCloseable(delegate);
        }
    }

    @Override
    public CharSequence valueBOf(int key) {
        if (key == VALUE_IS_NULL) {
            return null;
        }
        if (key == FILL_KEY) {
            return fillValue;
        }
        return delegate.valueBOf(key - 1);
    }

    @Override
    public CharSequence valueOf(int key) {
        if (key == VALUE_IS_NULL) {
            return null;
        }
        if (key == FILL_KEY) {
            return fillValue;
        }
        return delegate.valueOf(key - 1);
    }

    @Override
    public CharSequence valueOfOnce(int key) {
        if (key == VALUE_IS_NULL) {
            return null;
        }
        if (key == FILL_KEY) {
            return fillValue;
        }
        return delegate.valueOfOnce(key - 1);
    }

    private static final class FillSymbolConstant extends SymbolConstant {
        private FillSymbolConstant(CharSequence value) {
            super(value, FILL_KEY, false);
        }
    }
}
