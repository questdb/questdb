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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapWriter;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Describes the dictionary of one SYMBOL column to the Rust expression engine, which reads its texts where they are,
 * see {@code qdbr/src/kernel/expr/symbols.rs}. The files of a table's symbol map have the layout the engine reads, so
 * the description points at them and nothing copies a text. A dictionary without such files, that of a function, of a
 * union or of a live view, gets its texts copied, each once, as the batches bring its keys: such a dictionary only adds
 * keys until its execution ends.
 * <p>
 * A driver describes its columns before each evaluation with instances of its own, so no two threads share the
 * description or the copy. The description names the dictionary by an identity and a generation, by which the engine
 * tells that what it computed from the texts of the last batch still holds: another symbol table, or another
 * generation of the same one, is another dictionary, and so is that of the next execution. A static dictionary that
 * promises no generation may change its texts at any time: it is copied, and read by the engine, anew for each batch.
 */
public final class NativeDictionary implements QuietCloseable {
    private static final AtomicLong IDS = new AtomicLong();
    private final ColumnView view = new ColumnView();
    // the texts of the first keys of a dictionary that has no files, a STRING column of one row per key
    private ColumnBuffer copy;
    private int copiedCount;
    private long descriptor;
    private long generation;
    private long id;
    // the symbol table described last in this execution
    private @Nullable SymbolTable symbols;

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        if (descriptor != 0) {
            descriptor = Unsafe.free(descriptor, NativeExpressions.SYMBOLS_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Returns the address of the description of the dictionary of {@code column}, for the descriptor of the column in
     * the next evaluation, or 0 for a column that has none. The description is valid until the next call.
     */
    public long describe(ColumnView column, @Nullable MemoryTracker tracker) {
        final SymbolTable current = column.getSymbolTable();
        if (current == null) {
            return 0;
        }
        final SymbolMapReader reader = current.getBackingSymbolMapReader();
        final StaticSymbolTable dictionary = current.getStaticSymbolTable();
        final long currentGeneration = reader != null ? reader.getSymbolTableGeneration()
                : dictionary != null ? dictionary.getSymbolTableGeneration() : 0;
        if (current != symbols || currentGeneration != generation || currentGeneration == StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION) {
            symbols = current;
            generation = currentGeneration;
            id = IDS.incrementAndGet();
            copiedCount = 0;
            if (copy != null) {
                copy.clear();
            }
        }
        if (descriptor == 0) {
            descriptor = Unsafe.malloc(NativeExpressions.SYMBOLS_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
        final MemoryR offsets = reader != null ? reader.getSymbolOffsetsColumn() : null;
        if (offsets != null) {
            final MemoryR values = reader.getSymbolValuesColumn();
            final int count = reader.getSymbolCount();
            // no two keys of a symbol map have the same text; an empty map has no file of texts to address
            write(count, count == 0 ? 0 : offsets.getPageAddress(0) + SymbolMapWriter.keyToOffset(0),
                    count == 0 ? 0 : values.getPageAddress(0), count == 0 ? 0 : values.size(), NativeExpressions.SYMBOLS_DESC_FLAG_UNIQUE);
        } else {
            copy(current, keyCount(column, dictionary), tracker);
            write(copiedCount, view.getAuxAddress(), view.getDataAddress(), view.getDataSize(), 0);
        }
        return descriptor;
    }

    /**
     * Ends the execution: frees the copied texts and forgets the dictionary, whose identity no later execution uses.
     */
    public @Nullable Throwable release(@Nullable Throwable failure) {
        symbols = null;
        copiedCount = 0;
        view.ofAbsent();
        final ColumnBuffer released = copy;
        copy = null;
        return Misc.freeBestEffort(failure, released);
    }

    /** The number of keys from 0 on that hold every key of {@code column}. */
    private static int keyCount(ColumnView column, @Nullable StaticSymbolTable dictionary) {
        if (column.getLayout() != ColumnView.LAYOUT_FIXED || column.getDataSize() == 0) {
            return 0;
        }
        final int max = Vect.maxInt(column.getDataAddress(), column.getDataSize() / Integer.BYTES);
        // a key past those of a static dictionary is none of its keys
        return max < 0 ? 0 : dictionary != null ? Math.min(max, dictionary.getSymbolCount() - 1) + 1 : max + 1;
    }

    private void copy(SymbolTable table, int count, @Nullable MemoryTracker tracker) {
        if (copy == null) {
            copy = new ColumnBuffer(ColumnType.STRING, tracker, count);
            copy.clear();
        }
        for (; copiedCount < count; copiedCount++) {
            copy.appendStr(table.valueOf(copiedCount));
        }
        copy.publish(view, null);
    }

    private void write(int count, long offsets, long values, long valuesSize, int flags) {
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_OFFSETS_OFFSET, offsets);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_VALUES_OFFSET, values);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_VALUES_SIZE_OFFSET, valuesSize);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_ID_OFFSET, id);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_GENERATION_OFFSET, generation);
        Unsafe.putInt(descriptor + NativeExpressions.SYMBOLS_DESC_COUNT_OFFSET, count);
        Unsafe.putInt(descriptor + NativeExpressions.SYMBOLS_DESC_FLAGS_OFFSET, flags);
    }
}
