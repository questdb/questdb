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

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The WINDOW JOIN of the batch engine, over a right side that is collected, or over slices of a table. See
 * {@link NativeTimeJoins} for the objects, the batches, the output and the collected side, which knows the specification of
 * the join.
 * <p>
 * The output of a left batch has its columns as they are, and then a column for each call. The caller evaluates a filter
 * over both sides, and an argument that reads the left side, for each pair of a left and a right row: with
 * {@link NativeRowBatch#PROGRESS_EVALUATE} the batch has the pairs, with the columns the expressions read, those of the left
 * side and then those of the right one, and {@link #resolve} takes their values.
 * <p>
 * <b>A table.</b> A driver reads the rows of the windows of its left batches itself, a slice of the table at a time. After
 * {@link #beginSlice} the caller reads the rows of the slice, see {@link NativeSlices}, and hands those that pass its filter
 * back with {@link #pushSlice}. {@link #finishSlice} then ends the slice, and {@link #next} joins the {@link #sliceReady} first
 * rows of the batch, before the caller begins again with the rest. The rows that prevail are not among those of a slice: an
 * ASOF JOIN ahead adds them to the left side.
 */
public final class NativeWindowJoins {
    // a call: the code of its function (see qdb_aggregate_function), the type of its result, its arguments, ints that
    // count the dense columns of the right side or the arguments of the pairs, its constants, longs, and its position
    // in the query
    public static final int CALL_ARGS_OFFSET = 8;
    public static final int CALL_ARG_COUNT_OFFSET = 24;
    public static final int CALL_CONDITION_OFFSET = 36;
    public static final int CALL_FUNCTION_OFFSET = 0;
    public static final int CALL_PARAMS_OFFSET = 16;
    public static final int CALL_PARAM_COUNT_OFFSET = 28;
    public static final int CALL_POSITION_OFFSET = 32;
    public static final int CALL_RESULT_OFFSET = 4;
    public static final int CALL_SIZE = 40;
    // how far a window reaches back or ahead: a constant length, with -1 as the column, or that length times what a
    // LONG column of the left side says, over a divisor
    public static final int REACH_COLUMN_OFFSET = 8;
    public static final int REACH_LENGTH_OFFSET = 0;
    public static final int REACH_PER_OFFSET = 12;
    // the slices of a table: the keys, see KEY_ of NativeColumns, with the right column among those that the caller
    // hands back; the columns of these that the join reads, and the times; and the column of the times in a frame
    public static final int SLICES_COLUMNS_OFFSET = 16;
    public static final int SLICES_COLUMN_COUNT_OFFSET = 24;
    public static final int SLICES_FRAME_TIME_OFFSET = 40;
    public static final int SLICES_KEYS_OFFSET = 0;
    public static final int SLICES_KEY_COUNT_OFFSET = 8;
    public static final int SLICES_SIZE = 48;
    public static final int SLICES_TIME_OFFSET = 32;
    // a WINDOW join: the specification of its right side, or 0 and the slices of a table; its calls; the left columns
    // that the expressions over pairs read, the types of the arguments that they return, and -1 as the number of these
    // for a join without such expressions; how far a window reaches; the times of the left side; whether the latest row
    // before a window prevails; whether the first expression over pairs is a filter; and the left column with the time of
    // the row that prevails, or -1 when that is among the rows of the right side, and those with its values, one for each
    // column that the join reads
    public static final int WINDOW_AFTER_OFFSET = 80;
    public static final int WINDOW_BEFORE_OFFSET = 64;
    public static final int WINDOW_CALLS_OFFSET = 16;
    public static final int WINDOW_CALL_COUNT_OFFSET = 24;
    public static final int WINDOW_HAS_FILTER_OFFSET = 108;
    public static final int WINDOW_HAS_PREVAILING_OFFSET = 104;
    public static final int WINDOW_PAIR_ARGS_OFFSET = 48;
    public static final int WINDOW_PAIR_ARG_COUNT_OFFSET = 56;
    public static final int WINDOW_PAIR_LEFT_COUNT_OFFSET = 40;
    public static final int WINDOW_PAIR_LEFT_OFFSET = 32;
    public static final int WINDOW_PREVAILING_TIME_OFFSET = 112;
    public static final int WINDOW_PREVAILING_VALUES_OFFSET = 120;
    public static final int WINDOW_PREVAILING_VALUE_COUNT_OFFSET = 128;
    public static final int WINDOW_RIGHT_OFFSET = 0;
    public static final int WINDOW_SIZE = 136;
    public static final int WINDOW_SLICES_OFFSET = 8;
    public static final int WINDOW_TIME_OFFSET = 96;
    private static final MethodHandle BEGIN = NativeCalls.bind("qdb_time_begin_window", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle BEGIN_SLICE = NativeCalls.bind("qdb_time_begin_slice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_time_create_window", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPEC = NativeCalls.bind("qdb_time_create_window_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_time_destroy_window", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPEC = NativeCalls.bind("qdb_time_destroy_window_spec", null, JAVA_LONG);
    private static final MethodHandle FINISH_SLICE = NativeCalls.bind("qdb_time_finish_slice", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_time_next_window", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH_SLICE = NativeCalls.bind("qdb_time_push_slice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_time_renew_window", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RESOLVE = NativeCalls.bind("qdb_time_resolve_window", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle SLICES = NativeCalls.bind("qdb_time_window_slices", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SLICE_READY = NativeCalls.bind("qdb_time_slice_ready", JAVA_LONG, JAVA_LONG);

    private NativeWindowJoins() {
    }

    /**
     * Takes a left batch.
     */
    public static void begin(long driver, long side, long columns, int columnCount, int rows) {
        try {
            NativeCalls.check((long) BEGIN.invokeExact(driver, side, columns, columnCount, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes a left batch, or the rest of one, whose right rows lie in {@code table}, and which stays until its output is read.
     * Returns whether the driver has no rows for it yet.
     */
    public static boolean beginSlice(long driver, long table, long columns, int columnCount, int rows) {
        try {
            return NativeCalls.check((long) BEGIN_SLICE.invokeExact(driver, table, columns, columnCount, rows)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A driver of the join.
     */
    public static long create(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The specification that the {@link #WINDOW_SIZE} bytes at {@code window} describe. It keeps that of its right
     * side.
     */
    public static long createSpec(long window, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPEC.invokeExact(window, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long driver) {
        try {
            DESTROY.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroySpec(long spec) {
        try {
            DESTROY_SPEC.invokeExact(spec);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Goes on to bring the rows of the slice in order: {@link NativeRowBatch#PROGRESS_NOT_DONE} asks for another call.
     * The dictionaries have every key of the slice.
     */
    public static int finishSlice(long driver) {
        try {
            return (int) NativeCalls.check((long) FINISH_SLICE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Goes on with the left batch: {@link NativeRowBatch#PROGRESS_HAS_OUTPUT} has its rows, all of them or those before
     * the one that failed, and {@link NativeRowBatch#PROGRESS_NEEDS_INPUT} ends it. {@code side} is 0 for a join with a
     * table.
     */
    public static int next(long driver, long side, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT.invokeExact(driver, side, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes rows of the slice, at most a batch, which are in time order. A byte of {@code lasting} that is not 0 promises that
     * the texts of its column last as long as the driver.
     */
    public static void pushSlice(long driver, long columns, int columnCount, int rows, long lasting) {
        try {
            NativeCalls.check((long) PUSH_SLICE.invokeExact(driver, columns, columnCount, rows, lasting));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a driver as it was when it was new, after an execution that ended. It frees {@code excess} bytes of its
     * memory, or all that it can.
     */
    public static void renew(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes the values of the expressions over the pairs, a column each.
     */
    public static void resolve(long driver, long side, long columns, int columnCount) {
        try {
            NativeCalls.check((long) RESOLVE.invokeExact(driver, side, columns, columnCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The slices of a driver, see {@link NativeSlices}, which stay where they are as long as it does.
     */
    public static long slices(long driver) {
        try {
            return NativeCalls.check((long) SLICES.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number of the first left rows that have the rows of their windows.
     */
    public static int sliceReady(long driver) {
        try {
            return (int) NativeCalls.check((long) SLICE_READY.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
