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

package io.questdb.griffin.batch.kernel;

import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The rows that an index read selects among some rows of a frame, see {@code qdbr/src/kernel/key_rows}. One driver at a time
 * uses an object of it. The object starts with a span, which the driver writes: some rows of the frame, and what the
 * selected ones come from. It begins the span, and reads the rows in its order, as many at a time as it likes.
 */
public final class NativeKeyRows {
    /**
     * The keys that need no bits, see {@link #SPAN_BITS_OFFSET}.
     */
    public static final int MAX_COMPARED_KEYS = 16;
    /**
     * The address of a bit for each key, and the number of their words, for a span of symbols of more keys.
     */
    public static final int SPAN_BITS_OFFSET = 104;
    public static final int SPAN_BITS_SIZE_OFFSET = 112;
    /**
     * The rows of the frame, and whether the read goes from the last one to the first.
     */
    public static final int SPAN_END_ROW_OFFSET = 64;
    /**
     * The row of the partition that is row 0 of the frame. Before it is the bitmap index of the partition, see
     * {@code BitmapSnapshot}.
     */
    public static final int SPAN_FIRST_OFFSET = 48;
    public static final int SPAN_IS_BACKWARD_OFFSET = 72;
    /**
     * The address of the keys of the index, INTs, 0 for NULL, and their number.
     */
    public static final int SPAN_KEYS_OFFSET = 80;
    public static final int SPAN_KEY_COUNT_OFFSET = 88;
    public static final int SPAN_START_ROW_OFFSET = 56;
    /**
     * The address of the symbols of the rows of the frame, or 0 for a column without values.
     */
    public static final int SPAN_SYMBOLS_OFFSET = 96;
    private static final MethodHandle BEGIN_INDEX = NativeCalls.bind("qdb_key_rows_of_index", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BEGIN_MARKS = NativeCalls.bind("qdb_key_rows_of_marks", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BEGIN_SYMBOLS = NativeCalls.bind("qdb_key_rows_of_symbols", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BEGIN_WINDOWS = NativeCalls.bind("qdb_key_rows_of_windows", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_key_rows_create", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_key_rows_destroy", null, JAVA_LONG);
    private static final MethodHandle LIST_SYMBOLS = NativeCalls.bind("qdb_key_rows_list_symbols", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG,
            JAVA_LONG, JAVA_LONG);
    private static final MethodHandle MARK = NativeCalls.bind("qdb_key_rows_mark", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_key_rows_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_WINDOW = NativeCalls.bind("qdb_key_rows_next_window", JAVA_LONG, JAVA_LONG);

    private static final MethodHandle SORT = NativeCalls.bind("qdb_key_rows_sort", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeKeyRows() {
    }

    /**
     * Begins the span with the rows of its keys in its index, and returns the number of keys that it found: fewer than
     * all where a writer is about to change one, and the caller waits, and calls again.
     */
    public static long beginIndex(long rows) {
        try {
            return NativeCalls.check((long) BEGIN_INDEX.invokeExact(rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins the span without rows, which the caller adds all at once with {@link #mark}.
     */
    public static void beginMarks(long rows) {
        try {
            NativeCalls.check((long) BEGIN_MARKS.invokeExact(rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins the span with the rows whose symbol is one of its keys.
     */
    public static void beginSymbols(long rows) {
        try {
            NativeCalls.check((long) BEGIN_SYMBOLS.invokeExact(rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins the span, whose rows the caller adds: those of as many lists as the span has keys, in each window that
     * {@link #nextWindow} gives it.
     */
    public static void beginWindows(long rows) {
        try {
            NativeCalls.check((long) BEGIN_WINDOWS.invokeExact(rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long create(long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long rows) {
        try {
            DESTROY.invokeExact(rows);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the symbols of the keys of an index whose bits are set in the {@code wordCount} words at {@code keys} to
     * {@code output}, which has room for {@code count} of them, in the order of the keys and without NULL. The first bit
     * stands for the key {@code first}. Starts at the word {@code from} and returns the number of the symbols and, in the
     * high half, the word to go on with, behind the last one at the end.
     */
    public static long listSymbols(long keys, long wordCount, long first, long from, long output, long count) {
        try {
            return NativeCalls.check((long) LIST_SYMBOLS.invokeExact(keys, wordCount, first, from, output, count));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Adds {@code count} rows of the frame at {@code list}, INTs in any order, to a span that began with
     * {@link #beginMarks}, before it is read.
     */
    public static void mark(long rows, long list, long count) {
        try {
            NativeCalls.check((long) MARK.invokeExact(rows, list, count));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows of the span, at most {@code count}, as INTs at {@code output}, and returns their number: fewer
     * than {@code count} only with the last ones.
     */
    public static long next(long rows, long output, long count) {
        try {
            return NativeCalls.check((long) NEXT.invokeExact(rows, output, count));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins the next window of {@link #beginWindows}, once {@link #next} gave every row of the last one, and returns its
     * first row, and in the high half the row behind its last one; or 0 after the last window.
     */
    public static long nextWindow(long rows) {
        try {
            return NativeCalls.check((long) NEXT_WINDOW.invokeExact(rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the {@code count} INTs at {@code list}, rows of the span in any order, each once, to {@code sorted} in the order
     * of the span, and the place that each had in the list as an INT to {@code places}.
     */
    public static void sort(long rows, long list, long count, long sorted, long places) {
        try {
            NativeCalls.check((long) SORT.invokeExact(rows, list, count, sorted, places));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
