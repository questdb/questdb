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

package io.questdb.griffin.engine.functions.cast;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.Numbers;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Abstract base class for functions that cast a scalar value to symbol. Subclasses decode the
 * row's value to a 64-bit scalar in {@link #keyOf(Record)} (returning {@code nullKey} for NULL)
 * and format it in {@link #formatKey(long, StringSink)}. Text reads format directly without
 * minting dictionary keys; key reads mint keys in a native {@link CastToSymbolDictionary}.
 */
public abstract class AbstractCastToSymbolFunction extends SymbolFunction implements CastFunction {
    protected final Function arg;
    private final CastToSymbolDictionary dictionary = new CastToSymbolDictionary(true);
    private final long nullKey;
    private final int position;
    private final StringSink sink = new StringSink();
    private final StringSink sinkA = new StringSink();
    private final StringSink sinkB = new StringSink();
    private final DirectString symbolA = new DirectString();
    private final DirectString symbolB = new DirectString();

    public AbstractCastToSymbolFunction(Function arg) {
        this(arg, Numbers.LONG_NULL, 0);
    }

    /**
     * {@code position} is the position of the cast in the SQL text, where the errors of its dictionary point.
     */
    public AbstractCastToSymbolFunction(Function arg, int position) {
        this(arg, Numbers.LONG_NULL, position);
    }

    // keyOf() returns nullKey for a NULL value, which the dictionary therefore never holds.
    protected AbstractCastToSymbolFunction(Function arg, long nullKey, int position) {
        this.arg = arg;
        this.nullKey = nullKey;
        this.position = position;
    }

    @Override
    public void close() {
        try {
            releaseDictionary();
        } finally {
            arg.close();
        }
    }

    @Override
    public Function getArg() {
        return arg;
    }

    @Override
    public final int getInt(Record rec) {
        return internKey(keyOf(rec));
    }

    // Text reads mint no key: only a consumer of keys needs the dictionary, so one that reads text
    // alone, such as the table writer, makes the cast hold none.
    @Override
    public final CharSequence getSymbol(Record rec) {
        return textOf(keyOf(rec), sinkA);
    }

    @Override
    public final CharSequence getSymbolB(Record rec) {
        return textOf(keyOf(rec), sinkB);
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        releaseDictionary();
        arg.init(symbolTableSource, executionContext);
        dictionary.init(executionContext);
    }

    @Override
    public boolean isSymbolTableStatic() {
        return false;
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public @Nullable SymbolTable newSymbolTable() {
        return new CastToSymbolTable(dictionary);
    }

    @Override
    public boolean supportsKeyValueAccess() {
        // getInt() mints a key with one probe on the already-decoded scalar, never by hashing the
        // row's text, and valueOf() resolves it with one descriptor read. A key consumer such as
        // QWP egress should therefore take the key path and encode each distinct value once rather
        // than re-encoding it per row. Contrast CastStrToSymbolFunctionFactory.Func, whose getInt()
        // has to hash the row's text to produce a key at all: there the key buys nothing.
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(arg).val("::symbol");
    }

    @Override
    public CharSequence valueBOf(int key) {
        return dictionary.valueOf(key, symbolB);
    }

    @Override
    public CharSequence valueOf(int symbolKey) {
        return dictionary.valueOf(symbolKey, symbolA);
    }

    protected void formatKey(long key, StringSink sink) {
        sink.put(key);
    }

    protected int internKey(long value) {
        if (value == nullKey) {
            return SymbolTable.VALUE_IS_NULL;
        }
        final int key = dictionary.keyOf(value);
        if (key > -1) {
            return key;
        }
        sink.clear();
        formatKey(value, sink);
        try {
            return dictionary.put(value, sink);
        } catch (CairoException e) {
            throw e.position(position);
        }
    }

    protected abstract long keyOf(Record rec);

    /**
     * The text of {@code key}, as {@link #getSymbol} and {@link #getSymbolB} return it, which adds no key to the
     * dictionary.
     */
    protected final CharSequence keyText(long key, boolean secondary) {
        return textOf(key, secondary ? sinkB : sinkA);
    }

    private void releaseDictionary() {
        dictionary.clear();
        symbolA.clear();
        symbolB.clear();
    }

    private CharSequence textOf(long key, StringSink sink) {
        if (key == nullKey) {
            return null;
        }
        sink.clear();
        formatKey(key, sink);
        return sink;
    }
}
