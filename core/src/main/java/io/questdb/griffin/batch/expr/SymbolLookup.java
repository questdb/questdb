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

package io.questdb.griffin.batch.expr;

import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * A comparison in a program of a SYMBOL column of its input with values that no row changes, as {@code sym = 'a'} and
 * {@code sym IN ($1, $2)} are. {@link SymbolLookups} looks the keys of the values up in the dictionary of the column,
 * and the program, which names the lookup by its {@code id}, compares keys and reads no text.
 *
 * @param column    the column of the input
 * @param constants the values, among them null for NULL, or null for those of a slot
 * @param slot      the slot of the values, see {@link NativeSlot}, or -1 for constants
 */
record SymbolLookup(long id, int column, @Nullable ObjList<String> constants, int slot) {
    private static final AtomicLong IDS = new AtomicLong();

    static SymbolLookup of(int column, ObjList<String> constants) {
        return new SymbolLookup(IDS.incrementAndGet(), column, constants, -1);
    }

    static SymbolLookup of(int column, int slot) {
        return new SymbolLookup(IDS.incrementAndGet(), column, null, slot);
    }
}
