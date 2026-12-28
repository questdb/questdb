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
 * The rows of a table that one driver of a join by time or parallel ordered merge reads in place, a slice of the table at
 * a time: those of the windows of a left batch, see {@link NativeWindowJoins#beginSlice}, or of a range of time, see
 * {@link NativeSweepJoins#beginSpliceRows}, {@link #beginRange}, and {@link #beginRangeDesc}. {@link #next} returns
 * {@link NativeRowBatch#PROGRESS_NEEDS_INPUT} for a frame, see {@link NativeTimeJoins}, and
 * {@link NativeRowBatch#PROGRESS_HAS_OUTPUT} for rows, with the columns of the frame, until
 * {@link NativeRowBatch#PROGRESS_DONE_EARLY} at the end of the slice.
 */
public final class NativeSlices {
    private static final MethodHandle BEGIN_RANGE = NativeCalls.bind("qdb_time_slices_begin_range", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle BEGIN_RANGE_DESC = NativeCalls.bind("qdb_time_slices_begin_range_desc", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CLOSE_FRAME = NativeCalls.bind("qdb_time_close_slice_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_time_create_slices", JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_time_destroy_slices", null, JAVA_LONG);
    private static final MethodHandle FRAME = NativeCalls.bind("qdb_time_slice_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_time_next_slice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle OPEN_FRAME = NativeCalls.bind("qdb_time_open_slice_frame", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_time_renew_slices", JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeSlices() {
    }

    /**
     * Starts an ascending range slice {@code (fromExclusive, toInclusive]}, including leading NULL timestamps when
     * {@code hasNulls} is true.
     */
    public static void beginRange(long slices, long fromExclusive, long toInclusive, boolean hasNulls) {
        try {
            NativeCalls.check((long) BEGIN_RANGE.invokeExact(slices, fromExclusive, toInclusive, hasNulls ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Starts a descending range slice {@code (fromExclusive, toInclusive]}, emitting rows in reverse table order and
     * emitting NULL timestamps last when {@code hasNulls} is true.
     */
    public static void beginRangeDesc(long slices, long fromExclusive, long toInclusive, boolean hasNulls) {
        try {
            NativeCalls.check((long) BEGIN_RANGE_DESC.invokeExact(slices, fromExclusive, toInclusive, hasNulls ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Closes the frame that is open. A slice that goes on with its rows asks for it again.
     */
    public static void closeFrame(long slices) {
        try {
            NativeCalls.check((long) CLOSE_FRAME.invokeExact(slices));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Creates a standalone native slices handle reading timestamp column {@code timeColumn} using {@code allocator}.
     */
    public static long create(int timeColumn, long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(timeColumn, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Destroys a standalone slices handle created by {@link #create}.
     */
    public static void destroy(long slices) {
        try {
            DESTROY.invokeExact(slices);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number of the frame that the slice needs.
     */
    public static int frame(long slices) {
        try {
            return (int) NativeCalls.check((long) FRAME.invokeExact(slices));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Goes on to read the slice, see above.
     */
    public static int next(long slices, long table, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT.invokeExact(slices, table, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Opens the frame that the slice needs, see {@link NativeTimeJoins#openAsofFrame}.
     */
    public static void openFrame(long slices, long table, long frame) {
        try {
            NativeCalls.check((long) OPEN_FRAME.invokeExact(slices, table, frame));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Resets a standalone slices handle for reuse across executions, freeing up to {@code excess} retained bytes.
     */
    public static void renew(long slices, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(slices, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
