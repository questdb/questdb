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

import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.SymbolMapWriter;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Describes the dictionary of one SYMBOL column to the Rust expression engine, which reads its texts where they are,
 * see {@code qdbr/src/kernel/expr/symbols.rs}. The files of a table's symbol map have the layout the engine reads, so
 * the description points at them and nothing copies a text; nor does anything copy the dictionary of a SYMBOL that the
 * engine computed, see {@link NativeSymbolTable}, whether the column comes from an expression, a group's key or a UNION.
 * A dictionary without such files, that of a live view or of a cursor that Java computes, gets its texts copied, each
 * once, as the batches bring its keys: such a dictionary only adds keys until its execution ends.
 * <p>
 * A driver describes its columns before each evaluation with instances of its own, so no two threads share the
 * description or the copy. The description names the dictionary by an identity and a generation, by which the engine
 * tells that what it computed from the texts of the last batch still holds: another symbol table, or another
 * generation of the same one, is another dictionary, and so is that of the next execution. A static dictionary that
 * promises no generation may change its texts at any time: it is copied, and read by the engine, anew for each batch.
 * <p>
 * The description of a static dictionary has the keys of the values that programs compare its symbols with, see
 * {@link #add}.
 */
public final class NativeDictionary implements QuietCloseable {
    private static final AtomicLong IDS = new AtomicLong();
    private final KeptBlock description;
    private final ColumnView view = new ColumnView();
    // the texts of the first keys of a dictionary that has no files, a STRING column of one row per key
    private ColumnBuffer copy;
    private int copiedCount;
    private long generation;
    private long id;
    // the keys of the values that programs compare the symbols with, or null when none does
    private @Nullable SymbolLookups keys;
    // the symbol table described last in this execution
    private @Nullable SymbolTable symbols;

    public NativeDictionary() {
        this(null);
    }

    /**
     * {@code memory}: that of the description, which stays for the next execution then, or null.
     */
    public NativeDictionary(@Nullable ExecutionMemory memory) {
        this.description = new KeptBlock(memory);
    }

    /**
     * As {@link #release}, for the dictionaries of the columns of an input, null for a column without one.
     */
    public static @Nullable Throwable releaseAll(ObjList<NativeDictionary> dictionaries, @Nullable Throwable failure) {
        for (int i = 0, n = dictionaries.size(); i < n; i++) {
            final NativeDictionary dictionary = dictionaries.getQuick(i);
            if (dictionary != null) {
                failure = dictionary.release(failure);
            }
        }
        return failure;
    }

    /**
     * Of two descriptions of one dictionary, the one with more keys: each has those up to the last that its rows had. 0 is a
     * description of none.
     */
    public static long wider(long a, long b) {
        if (a == 0 || b == 0) {
            return a | b;
        }
        return Unsafe.getInt(b + NativeExpressions.SYMBOLS_DESC_COUNT_OFFSET) > Unsafe.getInt(a + NativeExpressions.SYMBOLS_DESC_COUNT_OFFSET) ? b : a;
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        description.destroy();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Returns the address of the description of the dictionary of {@code column}, for the descriptor of the column in
     * the next evaluation, or 0 for a column that has none. The description is valid until the next call.
     */
    public long describe(ColumnView column, @Nullable MemoryTracker tracker) {
        final SymbolTable symbols = source(column.getSymbolTable());
        if (symbols == null) {
            return 0;
        }
        final long data = column.getDataAddress();
        if (column.getLayout() != ColumnView.LAYOUT_FIXED || data == 0) {
            return describe(symbols, data, 0, 0, tracker);
        }
        final long totalRows = column.getDataSize() / Integer.BYTES;
        if (column.isConstant()) {
            final int start = column.getIdentityStart();
            if (start < 0 || start >= totalRows) {
                return describe(symbols, data, 0, 0, tracker);
            }
            return describe(symbols, data + ((long) start << 2), 0, 1, tracker);
        }
        if (column.isIdentity() && column.getIdentityStep() == 1 && column.getIdentityStart() > 0) {
            final int start = column.getIdentityStart();
            final long remaining = Math.max(0, totalRows - start);
            return describe(symbols, data + ((long) start << 2), 0, remaining, tracker);
        }
        return describe(symbols, data, 0, totalRows, tracker);
    }

    /**
     * Returns the address of the description of the dictionary of {@code column} over the {@code rowCount} rows of the
     * current batch, respecting the column's physical mapping so non-file symbol tables scan only the rows in the batch.
     */
    public long describe(ColumnView column, int rowCount, @Nullable MemoryTracker tracker) {
        final SymbolTable symbols = source(column.getSymbolTable());
        if (symbols == null) {
            return 0;
        }
        final long data = column.getDataAddress();
        if (column.getLayout() != ColumnView.LAYOUT_FIXED || data == 0 || rowCount <= 0) {
            return describe(symbols, data, 0, 0, tracker);
        }
        if (!column.isIdentity()) {
            return describe(symbols, data, column.getIndexAddress(), rowCount, tracker);
        }
        final int step = column.getIdentityStep();
        final int start = column.getIdentityStart();
        if (step == 0) {
            return describe(symbols, data + ((long) start << 2), 0, 1, tracker);
        }
        final int first = step > 0 ? start : start - (rowCount - 1);
        return describe(symbols, data + ((long) first << 2), 0, rowCount, tracker);
    }

    /**
     * Returns the address of the description of the dictionary {@code current}, until the next call, for a reader of
     * the {@code rowCount} rows listed at {@code rows}, an int each, or, where {@code rows} is 0, of the first
     * {@code rowCount} rows, of the column of keys at {@code data}. The other rows may hold anything.
     */
    public long describe(SymbolTable current, long data, long rows, long rowCount, @Nullable MemoryTracker tracker) {
        final SymbolMapReader reader = current.getBackingSymbolMapReader();
        final StaticSymbolTable dictionary = current.getStaticSymbolTable();
        final long currentGeneration = reader != null ? reader.getSymbolTableGeneration()
                : dictionary != null ? dictionary.getSymbolTableGeneration() : 0;
        final boolean isNew = current != symbols || currentGeneration != generation || currentGeneration == StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION;
        if (isNew) {
            symbols = current;
            generation = currentGeneration;
            id = IDS.incrementAndGet();
            copiedCount = 0;
            if (copy != null) {
                copy.clear();
            }
        }
        if (current instanceof NativeSymbolTable computed && computed.isShared()) {
            final long descriptor = description.get(NativeExpressions.SYMBOLS_DESC_SIZE, tracker);
            computed.describe(descriptor);
            return descriptor;
        }
        final MemoryR offsets = reader != null ? reader.getSymbolOffsetsColumn() : null;
        final long descriptor;
        if (offsets != null) {
            final MemoryR values = reader.getSymbolValuesColumn();
            final int count = reader.getSymbolCount();
            final SymbolMapReaderImpl backingMap = count > 0 && reader instanceof SymbolMapReaderImpl map
                    ? validSymbolMap(map, values) : null;
            descriptor = description.get(
                    backingMap != null
                            ? NativeExpressions.SYMBOLS_DESC_SIZE + NativeTimeJoins.SYMBOL_MAP_SIZE
                            : NativeExpressions.SYMBOLS_DESC_SIZE,
                    tracker
            );
            final long symbolMap = backingMap != null ? descriptor + NativeExpressions.SYMBOLS_DESC_SIZE : 0;
            // no two keys of a symbol map have the same text; an empty map has no file of texts to address
            write(descriptor, count, count == 0 ? 0 : offsets.getPageAddress(0) + SymbolMapWriter.keyToOffset(0),
                    count == 0 ? 0 : values.getPageAddress(0), count == 0 ? 0 : values.size(),
                    NativeExpressions.SYMBOLS_DESC_FLAG_UNIQUE | NativeExpressions.SYMBOLS_DESC_FLAG_FILES,
                    symbolMap);
            if (backingMap != null) {
                writeSymbolMap(symbolMap, descriptor, backingMap);
            }
        } else {
            descriptor = description.get(NativeExpressions.SYMBOLS_DESC_SIZE, tracker);
            copy(current, keyCount(data, rows, rowCount, dictionary), tracker);
            // nor have two keys of a static symbol table, which finds the key of a text
            write(descriptor, copiedCount, view.getAuxAddress(), view.getDataAddress(), view.getDataSize(),
                    dictionary != null ? NativeExpressions.SYMBOLS_DESC_FLAG_UNIQUE : 0, 0);
        }
        if (keys != null && dictionary != null) {
            keys.describe(descriptor, dictionary, isNew, tracker);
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
        if (keys != null) {
            keys.release();
        }
        description.release();
        return Misc.freeBestEffort(failure, released);
    }

    /**
     * Has the descriptions tell the keys of the values of {@code lookup}, whose slot is one of {@code values}, until the
     * execution ends.
     */
    void add(SymbolLookup lookup, NativeExecutionValues values) {
        if (keys == null) {
            keys = new SymbolLookups();
        }
        keys.add(lookup, values);
    }

    /**
     * Returns the address of the description of every symbol of {@code table}, valid until the next call.
     */
    public long describe(StaticSymbolTable table, @Nullable MemoryTracker tracker) {
        return describe(table, 0, 0, -1, tracker);
    }

    public long getAddress() {
        return description.getAddress();
    }

    /**
     * Returns the address of the description of {@code table}, which {@link #describe(ColumnView, MemoryTracker)} described
     * last, with every key of its columns so far, valid until the next call.
     */
    public long describeAll(SymbolTable table, @Nullable MemoryTracker tracker) {
        final SymbolTable current = source(table);
        final StaticSymbolTable dictionary = current != null ? current.getStaticSymbolTable() : null;
        // the copy of a dictionary that may change its texts has the keys of the last column only
        return dictionary != null ? describe(dictionary, tracker) : description.getAddress();
    }

    /**
     * The number of keys from 0 on that hold the key of each row, or every key where {@code rowCount} is -1, see {@link #describe}.
     */
    private static int keyCount(long data, long rows, long rowCount, @Nullable StaticSymbolTable dictionary) {
        if (rowCount <= 0) {
            return rowCount == 0 ? 0 : dictionary.getSymbolCount();
        }
        int max = -1;
        if (rows == 0) {
            max = Vect.maxInt(data, rowCount);
        } else {
            for (long i = 0; i < rowCount; i++) {
                max = Math.max(max, Unsafe.getInt(data + (long) Unsafe.getInt(rows + i * Integer.BYTES) * Integer.BYTES));
            }
        }
        // a key past those of a static dictionary is none of its keys
        return max < 0 ? 0 : dictionary != null ? Math.min(max, dictionary.getSymbolCount() - 1) + 1 : max + 1;
    }

    /**
     * The dictionary that {@code symbols} reads: the key of a group has that of the column the groups are of.
     */
    public static @Nullable SymbolTable source(@Nullable SymbolTable symbols) {
        SymbolTable source = symbols;
        while (source instanceof MapSymbolColumn key) {
            source = key.getSourceSymbolTable();
        }
        return source;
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

    private static @Nullable SymbolMapReaderImpl validSymbolMap(SymbolMapReaderImpl map, @Nullable MemoryR values) {
        final AbstractBitmapIndexReader index = map.getIndexReader();
        if (values == null
                || index == null
                || !index.isOpen()
                || index.getKeyCount() <= 0
                || index.getKeyBaseAddress() == 0
                || index.getValueBaseAddress() == 0
                || index.getValueMemorySize() <= 0
                || index.getValueBlockCapacity() < 0
                || map.getMaxHash() <= 0) {
            return null;
        }
        return map;
    }

    private static void writeSymbolMap(long desc, long dictionaryDesc, SymbolMapReaderImpl map) {
        final AbstractBitmapIndexReader index = map.getIndexReader();
        Vect.memset(desc, NativeTimeJoins.SYMBOL_MAP_SIZE, 0);
        Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_DICTIONARY_OFFSET, dictionaryDesc);
        Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_ENTRIES_OFFSET, index.getKeyBaseAddress() + BitmapIndexUtils.getKeyEntryOffset(0));
        Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_ENTRY_COUNT_OFFSET, index.getKeyCount());
        Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_BLOCKS_OFFSET, index.getValueBaseAddress());
        Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_BLOCKS_SIZE_OFFSET, index.getValueMemorySize());
        Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_BLOCK_MASK_OFFSET, index.getValueBlockCapacity());
        Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_MAX_HASH_OFFSET, map.getMaxHash());
    }

    private void write(long descriptor, int count, long offsets, long values, long valuesSize, int flags, long symbolMap) {
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_OFFSETS_OFFSET, offsets);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_VALUES_OFFSET, values);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_VALUES_SIZE_OFFSET, valuesSize);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_ID_OFFSET, id);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_GENERATION_OFFSET, generation);
        Unsafe.putInt(descriptor + NativeExpressions.SYMBOLS_DESC_COUNT_OFFSET, count);
        Unsafe.putInt(descriptor + NativeExpressions.SYMBOLS_DESC_FLAGS_OFFSET, flags);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_LOOKUPS_OFFSET, 0);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_LOOKUP_COUNT_OFFSET, 0);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_SYMBOL_MAP_OFFSET, symbolMap);
    }
}
