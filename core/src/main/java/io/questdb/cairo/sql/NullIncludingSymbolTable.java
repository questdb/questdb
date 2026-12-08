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

import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;

/**
 * Decorates a {@link StaticSymbolTable} to report {@link #containsNullValue()} as {@code true}
 * for operators and functions that can synthesize {@link SymbolTable#VALUE_IS_NULL}, such as
 * {@code lag}/{@code lead}, symbol aggregates over empty windows, or {@code SAMPLE BY ... FILL}.
 */
public final class NullIncludingSymbolTable implements StaticSymbolTable, QuietCloseable {
    private final StaticSymbolTable delegate;
    private final boolean isOwned;

    public NullIncludingSymbolTable(StaticSymbolTable delegate, boolean isOwned) {
        this.delegate = delegate;
        this.isOwned = isOwned;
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
    public CharSequence valueBOf(int key) {
        return delegate.valueBOf(key);
    }

    @Override
    public CharSequence valueOf(int key) {
        return delegate.valueOf(key);
    }
}
