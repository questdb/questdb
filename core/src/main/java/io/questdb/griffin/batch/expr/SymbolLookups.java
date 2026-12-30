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

import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

/**
 * The lookups of the values that programs compare a SYMBOL column with, and the keys that its dictionary has for them.
 * {@link NativeDictionary} describes the keys to the programs along with the dictionary: another
 * dictionary, or the same one with another generation or number of keys, has them looked up again, and so does every
 * batch of a dictionary without a stable generation. A program that finds no keys compares the texts.
 */
final class SymbolLookups {
    // without the keys, a program computes the comparison once for each key of the dictionary, about as many as this in
    // the time of a lookup: for a longer list that is faster
    private static final int KEYS_PER_LOOKUP = 4;
    private static final int MIN_LOOKUPS = 16;
    private final ObjList<SymbolLookup> lookups = new ObjList<>();
    private final StringSink sink = new StringSink();
    private final Utf8SplitString utf8 = new Utf8SplitString();
    // the values of the slots of each lookup
    private final ObjList<NativeExecutionValues> values = new ObjList<>();
    private final ColumnView view = new ColumnView();
    private final DirectString text = new DirectString();
    // the descriptions of the lookups, then their keys
    private long address;
    private long capacity;
    // the lookups whose keys the current dictionary has
    private int describedCount;
    private boolean hasNonUtf8;
    private int symbolCount;
    private @Nullable MemoryTracker tracker;

    /**
     * The first {@code count} values of {@code values}, a column of STRINGs.
     */
    static ObjList<String> textsOf(ColumnView values, int count) {
        final ObjList<String> texts = new ObjList<>(count);
        final DirectString text = new DirectString();
        for (int i = 0; i < count; i++) {
            texts.add(Chars.toString(stringAt(values, i, text)));
        }
        return texts;
    }

    /**
     * Has the keys of {@code lookup}, whose slot is one of {@code values}, looked up until the next {@link #release}.
     */
    void add(SymbolLookup lookup, NativeExecutionValues values) {
        lookups.add(lookup);
        this.values.add(values);
        symbolCount = -1;
    }

    /**
     * Writes the keys to {@code descriptor}, the description of {@code dictionary}, see
     * {@link NativeExpressions#SYMBOLS_DESC_LOOKUPS_OFFSET}. {@code isNew}: the last call was for another dictionary, or
     * another generation of it.
     */
    void describe(long descriptor, StaticSymbolTable dictionary, boolean isNew, @Nullable MemoryTracker tracker) {
        final int count = dictionary.getSymbolCount();
        if (isNew || count != symbolCount) {
            // a failure leaves the keys of no dictionary
            symbolCount = -1;
            lookUp(dictionary, Math.max(count / KEYS_PER_LOOKUP, MIN_LOOKUPS), tracker);
            symbolCount = count;
        }
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_LOOKUPS_OFFSET, address);
        Unsafe.putLong(descriptor + NativeExpressions.SYMBOLS_DESC_LOOKUP_COUNT_OFFSET, describedCount);
    }

    void release() {
        lookups.clear();
        values.clear();
        view.ofAbsent();
        describedCount = 0;
        symbolCount = -1;
        address = Unsafe.free(address, capacity, MemoryTag.NATIVE_DEFAULT, tracker);
        capacity = 0;
        tracker = null;
    }

    private static int keyOf(StaticSymbolTable dictionary, @Nullable CharSequence value) {
        return value != null ? dictionary.keyOf(value) : SymbolTable.VALUE_IS_NULL;
    }

    private static @Nullable CharSequence stringAt(ColumnView values, int row, DirectString text) {
        final long value = values.variableAddress(row);
        final int length = Unsafe.getInt(value);
        return length < 0 ? null : text.of(value + Integer.BYTES, length);
    }

    private int countOf(int index) {
        final SymbolLookup lookup = lookups.getQuick(index);
        return lookup.constants() != null ? lookup.constants().size() : values.getQuick(index).getValueCount(lookup.slot());
    }

    /**
     * The key of value {@code row} of the slot in {@code view}.
     */
    private int keyAt(StaticSymbolTable dictionary, int row) {
        sink.clear();
        return switch (view.getLayout()) {
            case ColumnView.LAYOUT_ABSENT -> SymbolTable.VALUE_IS_NULL;
            case ColumnView.LAYOUT_STRING -> keyOf(dictionary, stringAt(view, row, text));
            case ColumnView.LAYOUT_VARCHAR, ColumnView.LAYOUT_VARCHAR_SLICE, ColumnView.LAYOUT_DICT -> {
                final Utf8Sequence value = view.varchar(row, utf8);
                if (value == null) {
                    yield SymbolTable.VALUE_IS_NULL;
                }
                // non-canonical UTF-8 may still match via Utf8s.equalsUtf16 spelling rules; omit lookup so Rust compares texts
                if (!Utf8s.utf8ToUtf16(value, sink)) {
                    hasNonUtf8 = true;
                    yield SymbolTable.VALUE_NOT_FOUND;
                }
                yield dictionary.keyOf(sink);
            }
            default -> {
                final char value = (char) Unsafe.getShort(view.fixedAddress(row, 1));
                sink.put(value);
                // = reads the CHAR 0 as NULL
                yield value != 0 ? dictionary.keyOf(sink) : SymbolTable.VALUE_IS_NULL;
            }
        };
    }

    /**
     * Looks up the values of each lookup of at most {@code maxCount} of them.
     */
    private void lookUp(StaticSymbolTable dictionary, int maxCount, @Nullable MemoryTracker tracker) {
        final int n = lookups.size();
        long size = (long) n * NativeExpressions.LOOKUP_DESC_SIZE;
        for (int i = 0; i < n; i++) {
            final int count = countOf(i);
            size += count <= maxCount ? (long) count * Integer.BYTES : 0;
        }
        if (size > capacity) {
            address = Unsafe.free(address, capacity, MemoryTag.NATIVE_DEFAULT, this.tracker);
            capacity = 0;
            this.tracker = tracker;
            address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT, tracker);
            capacity = size;
        }
        describedCount = 0;
        long key = address + (long) n * NativeExpressions.LOOKUP_DESC_SIZE;
        for (int i = 0; i < n; i++) {
            final int count = countOf(i);
            if (count > maxCount) {
                continue;
            }
            final long keys = key;
            final SymbolLookup lookup = lookups.getQuick(i);
            final NativeExecutionValues source = values.getQuick(i);
            hasNonUtf8 = false;
            if (lookup.constants() != null) {
                for (int j = 0; j < count; j++) {
                    final int found = keyOf(dictionary, lookup.constants().getQuick(j));
                    if (found != SymbolTable.VALUE_NOT_FOUND) {
                        Unsafe.putInt(key, found);
                        key += Integer.BYTES;
                    }
                }
            } else {
                final int slot = lookup.slot();
                final int chunks = source.getChunkCount(slot);
                if (chunks == 0) {
                    source.getValues(slot, view);
                    for (int j = 0; j < count; j++) {
                        final int found = keyAt(dictionary, j);
                        if (hasNonUtf8) {
                            break;
                        }
                        if (found != SymbolTable.VALUE_NOT_FOUND) {
                            Unsafe.putInt(key, found);
                            key += Integer.BYTES;
                        }
                    }
                } else {
                    for (int c = 0; c < chunks && !hasNonUtf8; c++) {
                        source.getChunkValues(slot, c, view);
                        final int chunkRows = source.getChunkRowCount(slot, c);
                        for (int j = 0; j < chunkRows; j++) {
                            final int found = keyAt(dictionary, j);
                            if (hasNonUtf8) {
                                break;
                            }
                            if (found != SymbolTable.VALUE_NOT_FOUND) {
                                Unsafe.putInt(key, found);
                                key += Integer.BYTES;
                            }
                        }
                    }
                }
            }
            if (hasNonUtf8) {
                key = keys;
                continue;
            }
            final long description = address + (long) describedCount++ * NativeExpressions.LOOKUP_DESC_SIZE;
            Unsafe.putLong(description + NativeExpressions.LOOKUP_DESC_ID_OFFSET, lookup.id());
            Unsafe.putLong(description + NativeExpressions.LOOKUP_DESC_KEYS_OFFSET, keys);
            Unsafe.putLong(description + NativeExpressions.LOOKUP_DESC_COUNT_OFFSET, (key - keys) / Integer.BYTES);
        }
    }
}
