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


package io.questdb.griffin.batch;

import io.questdb.cairo.sql.StaticSymbolTable;
import org.jetbrains.annotations.Nullable;

/**
 * The keys of fixed values in the dictionary of a SYMBOL column, which a kernel that caches them binds to each batch:
 * a batch that brings another dictionary, or the same one with another value count or generation, translates them
 * again, and so does every batch of a dictionary without a stable generation. A kernel forgets the keys when its
 * values change.
 */
final class DictionaryKeys {
    private final Translation translation;
    private @Nullable StaticSymbolTable dictionary;
    private long generation;
    private int symbolCount;

    DictionaryKeys(Translation translation) {
        this.translation = translation;
    }

    /**
     * Binds the keys to {@code current}, the dictionary of a batch, translating them unless they are the keys of its
     * values; returns false, and translates nothing, when the batch has no static dictionary.
     */
    boolean bind(@Nullable StaticSymbolTable current) {
        if (current == null) {
            dictionary = null;
            return false;
        }
        final int count = current.getSymbolCount();
        final long currentGeneration = current.getSymbolTableGeneration();
        if (current != dictionary || count != symbolCount || currentGeneration == StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION
                || currentGeneration != generation) {
            translation.translate(current);
            dictionary = current;
            generation = currentGeneration;
            symbolCount = count;
        }
        return true;
    }

    void forget() {
        dictionary = null;
    }

    /** Records that the keys are those of {@code dictionary}'s values, which another part translated. */
    void of(StaticSymbolTable dictionary) {
        this.dictionary = dictionary;
        generation = dictionary.getSymbolTableGeneration();
        symbolCount = dictionary.getSymbolCount();
    }

    @FunctionalInterface
    interface Translation {
        /** Translates the values into keys of {@code dictionary}. */
        void translate(StaticSymbolTable dictionary);
    }
}
