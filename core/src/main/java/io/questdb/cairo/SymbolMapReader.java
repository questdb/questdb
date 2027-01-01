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

package io.questdb.cairo;


import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;

/**
 * Gets the properties of a symbol map, whether symbols in a table are
 * cached, what the table symbol capacity is, updating the symbol count of a table.
 */
public interface SymbolMapReader extends StaticSymbolTable {

    /**
     * Adds the keys of the symbols to the list in the order of their values, as {@link #copySortedKeysTo(IntList)}
     * does.
     */
    void copySortedKeysTo(DirectIntList keys);

    /**
     * Adds the keys of the symbols, 0 to the symbol count, to the list in the order of their values: by UTF-16 code
     * units, as {@link String#compareTo(String)} orders them. A reader of a table keeps the order it sorted while its
     * symbols stay the same, for every query that reads the table through it. Only the thread that owns the reader
     * calls it, since the reader keeps the order in state of its own; the views of {@link #newSymbolTableView()} that
     * parallel workers read are not symbol map readers.
     */
    void copySortedKeysTo(IntList keys);

    @Override
    default SymbolMapReader getBackingSymbolMapReader() {
        return this;
    }

    int getSymbolCapacity();

    /**
     * Returns true when this reader already holds cached sorted symbol key order covering its current
     * symbol count, so {@link #copySortedKeysTo(DirectIntList)} copies without sorting.
     */
    default boolean hasSortedKeys() {
        return false;
    }

    // Mapped memory to the .o file
    MemoryR getSymbolOffsetsColumn();

    // Mapped memory to the .c file
    MemoryR getSymbolValuesColumn();

    /**
     * @return true if symbol table is cached, otherwise false.
     */
    boolean isCached();

    /**
     * @return true if table reader is deleted, otherwise false.
     */
    boolean isDeleted();

    StaticSymbolTable newSymbolTableView();

    /**
     * @param count number of symbols to update symbol table to
     */
    void updateSymbolCount(int count);
}
