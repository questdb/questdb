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

import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import org.jetbrains.annotations.Nullable;

/**
 * The dictionary of a SYMBOL result of the Rust expression engine, which the state of the expression collects as it
 * computes texts. It grows from batch to batch and keeps the key of a text until the state opens again, but it belongs to
 * one state: the keys that two states give a text differ, so a reader of both compares texts. A text may move as the
 * dictionary grows, so a reader is done with it before the state evaluates the next batch, and reads on the thread of
 * the state.
 */
public final class NativeSymbolTable implements SymbolTable {
    // the table whose dictionary this one reads: itself, or the one it is a view of
    private final NativeSymbolTable source;
    private final DirectString textA = new DirectString();
    private final DirectString textB = new DirectString();
    private int count;
    private long offsets;
    private long values;

    public NativeSymbolTable() {
        this.source = this;
    }

    private NativeSymbolTable(NativeSymbolTable source) {
        this.source = source;
    }

    /** Forgets every key, as the execution ends. */
    public void clear() {
        count = 0;
        offsets = 0;
        values = 0;
    }

    /**
     * Another reader of the dictionary {@code symbols} of a computed SYMBOL: one that an expression collects, or that a
     * function has.
     */
    static @Nullable SymbolTable newView(SymbolTable symbols) {
        return symbols instanceof NativeSymbolTable dictionary ? dictionary.newView() : ((SymbolFunction) symbols).newSymbolTable();
    }

    /** Another reader of the same dictionary, with texts of its own, which sees the keys this one sees. */
    public NativeSymbolTable newView() {
        return new NativeSymbolTable(source);
    }

    /**
     * Reads the dictionary at {@code descriptor}, see {@link NativeExpressions#OUTPUT_DESC_SYMBOLS_OFFSET}, which stays
     * in place until the next batch.
     */
    public NativeSymbolTable of(long descriptor) {
        count = Unsafe.getInt(descriptor + NativeExpressions.SYMBOLS_DESC_COUNT_OFFSET);
        offsets = Unsafe.getLong(descriptor + NativeExpressions.SYMBOLS_DESC_OFFSETS_OFFSET);
        values = Unsafe.getLong(descriptor + NativeExpressions.SYMBOLS_DESC_VALUES_OFFSET);
        return this;
    }

    /** Every key stays valid without the row that has it. */
    @Override
    public boolean supportsKeyValueAccess() {
        return true;
    }

    @Override
    public @Nullable CharSequence valueBOf(int key) {
        return source.text(key, textB);
    }

    @Override
    public @Nullable CharSequence valueOf(int key) {
        return source.text(key, textA);
    }

    private @Nullable CharSequence text(int key, DirectString view) {
        if (key < 0 || key >= count) {
            return null;
        }
        final long text = values + Unsafe.getLong(offsets + (long) key * Long.BYTES);
        final int length = Unsafe.getInt(text);
        return length < 0 ? null : view.of(text + Integer.BYTES, length);
    }
}
