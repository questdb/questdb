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

import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import org.jetbrains.annotations.Nullable;

/**
 * The dictionary of a SYMBOL result of the Rust expression engine. That of a SYMBOL the engine computes belongs to the
 * execution: the drivers share it, see {@link SharedDictionaries}, so a key means the same text in the batches of all of
 * them, and a text keeps its key and its place until the execution ends. Any thread reads it, through a view of its own,
 * while others add keys; not every key below the largest one has a text.
 * <p>
 * A SYMBOL that passes through the engine keeps the dictionary it had. The texts of one that Java copied for the engine,
 * see {@link NativeDictionary}, move as it grows, so its reader is on the thread of the state, and is done with a text
 * before the state evaluates the next batch.
 */
public final class NativeSymbolTable implements SymbolTable {
    // the table whose dictionary this one reads: itself, or the one it is a view of
    private final NativeSymbolTable source;
    private final DirectString textA = new DirectString();
    private final DirectString textB = new DirectString();
    private int count;
    private int flags;
    private long id;
    // the offsets of the texts in the values, or the segments of a shared dictionary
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
        flags = 0;
        id = 0;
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
     * in place until the next batch. 0 stands for one without keys: that of a constant NULL.
     */
    public NativeSymbolTable of(long descriptor) {
        if (descriptor == 0) {
            clear();
            return this;
        }
        count = Unsafe.getInt(descriptor + NativeExpressions.SYMBOLS_DESC_COUNT_OFFSET);
        flags = Unsafe.getInt(descriptor + NativeExpressions.SYMBOLS_DESC_FLAGS_OFFSET);
        id = Unsafe.getLong(descriptor + NativeExpressions.SYMBOLS_DESC_ID_OFFSET);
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

    /** Writes the {@link NativeExpressions#SYMBOLS_DESC_SIZE description} of the shared dictionary to {@code descriptor}. */
    void describe(long descriptor) {
        assert isShared();
        Unsafe.setMemory(descriptor, NativeExpressions.SYMBOLS_DESC_SIZE, (byte) 0);
        Unsafe.putInt(descriptor + NativeExpressions.SYMBOLS_DESC_FLAGS_OFFSET, source.flags);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_ID_OFFSET, source.id);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_OFFSETS_OFFSET, source.offsets);
    }

    /** Whether the dictionary is one that the drivers of an execution share. */
    boolean isShared() {
        return (source.flags & NativeExpressions.SYMBOLS_DESC_FLAG_SHARED) != 0;
    }

    /** The address of the text of {@code key} in the segments of a shared dictionary, or 0 for a key without one. */
    private long sharedText(int key) {
        final long position = (long) key + (1L << NativeExpressions.DIRECTORY_FIRST_SEGMENT_BITS);
        final int bits = 63 - Long.numberOfLeadingZeros(position);
        final long segment = Unsafe.getLongVolatile(offsets + (long) (bits - NativeExpressions.DIRECTORY_FIRST_SEGMENT_BITS) * Long.BYTES);
        return segment != 0 ? Unsafe.getLongVolatile(segment + (position ^ (1L << bits)) * Long.BYTES) : 0;
    }

    private @Nullable CharSequence text(int key, DirectString view) {
        final long text;
        if (key < 0) {
            return null;
        }
        if ((flags & NativeExpressions.SYMBOLS_DESC_FLAG_SHARED) != 0) {
            text = sharedText(key);
        } else {
            text = key < count ? values + Unsafe.getLong(offsets + (long) key * Long.BYTES) : 0;
        }
        if (text == 0) {
            return null;
        }
        final int length = Unsafe.getInt(text);
        return length < 0 ? null : view.of(text + Integer.BYTES, length);
    }
}
