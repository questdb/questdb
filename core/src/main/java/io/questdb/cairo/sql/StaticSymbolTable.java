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

public interface StaticSymbolTable extends SymbolTable, SymbolLookup {

    long NO_SYMBOL_TABLE_GENERATION = -1;

    boolean containsNullValue();

    @Override
    default StaticSymbolTable getStaticSymbolTable() {
        return this;
    }

    int getSymbolCount();

    /**
     * Returns a stable generation for the key-to-value mapping. Implementations increment the
     * generation whenever an existing key may resolve to a different value. Implementations that
     * cannot provide this guarantee return {@link #NO_SYMBOL_TABLE_GENERATION}.
     */
    default long getSymbolTableGeneration() {
        return NO_SYMBOL_TABLE_GENERATION;
    }

    /**
     * Resolves {@code value} like {@link #keyOf(CharSequence)}. {@code cachedKey} is the key an
     * earlier call returned for the same value; an implementation that can confirm it without a
     * dictionary lookup, and without retaining anything on the heap, may answer it directly.
     */
    default int keyOf(CharSequence value, int cachedKey) {
        return keyOf(value);
    }

    @Override
    default boolean supportsKeyValueAccess() {
        return true;
    }
}
