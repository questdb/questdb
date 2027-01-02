/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.griffin.batch.kernel;

import io.questdb.cairo.ColumnType;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.Nullable;

import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The UNNEST of the Rust engine, see {@code qdbr/src/kernel/unnest}: it returns each row of a batch once for each element
 * of the longest of its lists, with these elements.
 */
public final class NativeUnnest {
    private static final MethodHandle BEGIN = NativeCalls.bind("qdb_unnest_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_unnest_create", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_unnest_destroy", null, JAVA_LONG);
    private static final int FIELD_NAME_OFFSET = 0;
    private static final int FIELD_NAME_SIZE_OFFSET = 8;
    private static final int FIELD_SIZE = 24;
    private static final int FIELD_TYPE_OFFSET = 16;
    private static final MethodHandle FREE_DOCUMENTS = NativeCalls.bind("qdb_unnest_free_documents", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final int LIST_COLUMN_OFFSET = 0;
    private static final int LIST_FIELDS_OFFSET = 8;
    private static final int LIST_FIELD_COUNT_OFFSET = 16;
    private static final int LIST_MAX_VALUE_SIZE_OFFSET = 24;
    private static final int LIST_SIZE = 32;
    private static final int LIST_TYPE_OFFSET = 4;
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_unnest_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_unnest_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final int SPEC_HAS_ORDINALITY_OFFSET = 24;
    private static final int SPEC_LISTS_OFFSET = 8;
    private static final int SPEC_LIST_COUNT_OFFSET = 16;
    private static final int SPEC_PASSED_OFFSET = 0;
    private static final int SPEC_SIZE = 32;

    private NativeUnnest() {
    }

    /**
     * Begins the batch of {@code rowCount} rows that {@code columns} describes, once the output of the last one is out. The
     * columns stay until all rows are out. {@code isFromTail}: of the rows with a list that failed, the last one is the one
     * that {@link #next} reports, before the rows behind it.
     */
    public static void begin(long unnest, long columns, int columnCount, int rowCount, boolean isFromTail) {
        try {
            NativeCalls.check((long) BEGIN.invokeExact(unnest, columns, (long) columnCount, (long) rowCount, isFromTail ? 1L : 0L));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * An UNNEST of the lists in the columns {@code columns} of its input. A list is an array, or with names in
     * {@code jsonNames} a JSON array, a VARCHAR, whose elements have fields of these names and of the types in
     * {@code jsonTypes}; a text of more than {@code maxJsonValueSize} bytes there is an error. The output has the first
     * {@code passedCount} columns of the input, a column for each array and for each field, and with {@code hasOrdinality}
     * the number of the element.
     */
    public static long create(int passedCount, IntList columns, IntList types, ObjList<@Nullable ObjList<Utf8String>> jsonNames, ObjList<IntList> jsonTypes,
                              int maxJsonValueSize, boolean hasOrdinality, long allocator) {
        final int listCount = columns.size();
        long size = SPEC_SIZE + (long) listCount * LIST_SIZE;
        for (int i = 0; i < listCount; i++) {
            final ObjList<Utf8String> names = jsonNames.getQuick(i);
            for (int j = 0, m = names != null ? names.size() : 0; j < m; j++) {
                size += FIELD_SIZE + names.getQuick(j).size();
            }
        }
        final long spec = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            final long lists = spec + SPEC_SIZE;
            Unsafe.putLong(spec + SPEC_PASSED_OFFSET, passedCount);
            Unsafe.putLong(spec + SPEC_LISTS_OFFSET, lists);
            Unsafe.putLong(spec + SPEC_LIST_COUNT_OFFSET, listCount);
            Unsafe.putLong(spec + SPEC_HAS_ORDINALITY_OFFSET, hasOrdinality ? 1 : 0);
            long next = lists + (long) listCount * LIST_SIZE;
            long name = spec + size;
            for (int i = 0; i < listCount; i++) {
                final ObjList<Utf8String> names = jsonNames.getQuick(i);
                final int fieldCount = names != null ? names.size() : 0;
                final long list = lists + (long) i * LIST_SIZE;
                Unsafe.putInt(list + LIST_COLUMN_OFFSET, columns.getQuick(i));
                Unsafe.putInt(list + LIST_TYPE_OFFSET, names != null ? ColumnType.UNDEFINED : types.getQuick(i));
                Unsafe.putLong(list + LIST_FIELDS_OFFSET, next);
                Unsafe.putLong(list + LIST_FIELD_COUNT_OFFSET, fieldCount);
                Unsafe.putLong(list + LIST_MAX_VALUE_SIZE_OFFSET, maxJsonValueSize);
                for (int j = 0; j < fieldCount; j++, next += FIELD_SIZE) {
                    final Utf8String text = names.getQuick(j);
                    // the names lie at the end, the last one first
                    name -= text.size();
                    text.writeTo(name, 0, text.size());
                    Unsafe.putLong(next + FIELD_NAME_OFFSET, name);
                    Unsafe.putLong(next + FIELD_NAME_SIZE_OFFSET, text.size());
                    Unsafe.putLong(next + FIELD_TYPE_OFFSET, jsonTypes.getQuick(i).getQuick(j));
                }
            }
            return NativeCalls.check((long) CREATE.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        } finally {
            Unsafe.free(spec, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    public static void destroy(long unnest) {
        try {
            DESTROY.invokeExact(unnest);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Frees the memory that parsing documents took, if it is much, and returns whether it did. A row that is not all out
     * needs it: it stays unless {@code isForced}, and else the next call parses the documents of the row again.
     */
    public static boolean freeDocuments(long unnest, boolean isForced) {
        try {
            return NativeCalls.check((long) FREE_DOCUMENTS.invokeExact(unnest, isForced ? 1L : 0L)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows, at most {@code limit}, to {@code batch}, see {@link NativeRowBatch}, and returns
     * {@link NativeRowBatch#PROGRESS_NEEDS_INPUT}, {@link NativeRowBatch#PROGRESS_HAS_OUTPUT}, or, without rows,
     * {@link NativeRowBatch#PROGRESS_FAILED}. A call that runs out of memory can be made again.
     */
    public static int next(long unnest, long batch, long limit) {
        try {
            return (int) NativeCalls.check((long) NEXT.invokeExact(unnest, batch, limit));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Has the operator forget its batch for the next execution, and free {@code excessBytes} bytes, if it has as many.
     */
    public static void renew(long unnest, long excessBytes) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(unnest, excessBytes));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
