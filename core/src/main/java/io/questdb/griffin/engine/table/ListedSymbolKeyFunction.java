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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.CharSequenceHashSet;

/**
 * The key of a scan of one key that a list of values in the filter also restricts: a scan that resolves its key through
 * {@link #keyOf} reads no rows when the value of an execution is not in the list.
 */
public final class ListedSymbolKeyFunction extends StrFunction implements UnaryFunction {
    private final Function key;
    private final CharSequenceHashSet values;

    public ListedSymbolKeyFunction(Function key, CharSequenceHashSet values) {
        this.key = key;
        this.values = values;
    }

    /**
     * The symbol key of the function's value, see {@link StaticSymbolTable#keyOf(CharSequence, int)}, or
     * {@link SymbolTable#VALUE_NOT_FOUND} when a list the function restricts it to lacks the value.
     */
    public static int keyOf(StaticSymbolTable symbolTable, Function key, int cachedKey) {
        final CharSequence value = key.getStrA(null);
        while (key instanceof ListedSymbolKeyFunction listed) {
            if (!listed.values.contains(value)) {
                return SymbolTable.VALUE_NOT_FOUND;
            }
            key = listed.key;
        }
        return symbolTable.keyOf(value, cachedKey);
    }

    @Override
    public Function getArg() {
        return key;
    }

    @Override
    public CharSequence getStrA(Record rec) {
        return key.getStrA(rec);
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return key.getStrB(rec);
    }

    @Override
    public int getStrLen(Record rec) {
        return key.getStrLen(rec);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(key);
    }
}
