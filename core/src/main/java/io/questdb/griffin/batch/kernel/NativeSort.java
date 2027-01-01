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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * What the sort kernel of qdbr shares with the operators of the batch engine that sort, see {@link NativeOrderBy} and
 * {@link NativeWindow}: the descriptor of a key; and the merge of streams whose rows are in order. An address a call takes
 * is read only during the call. A failed call throws a {@code CairoException}, flagged out of memory when the allocator
 * refused.
 */
public final class NativeSort {
    // variable-width gather kinds matching qdbr/src/kernel/sort/streams.rs
    public static final int GATHER_VAR_BINARY = 2;
    public static final int GATHER_VAR_STRING = 1;
    public static final int GATHER_VAR_VARCHAR = 0;
    // a key: ints, the column it reads, the column type, the flags below, and one that qdbr sets
    public static final int KEY_COLUMN_OFFSET = 0;
    public static final int KEY_FLAGS_OFFSET = 8;
    public static final int KEY_HAS_NULL_ORDER = 2;
    public static final int KEY_IS_DESC = 1;
    public static final int KEY_IS_NULLS_FIRST = 4;
    public static final int KEY_IS_RANKED = 8;
    public static final int KEY_SIZE = 16;
    public static final int KEY_SYMBOL_COUNT_OFFSET = 12;
    public static final int KEY_TYPE_OFFSET = 4;
    // the rows of a step of a merge: the address of the stretches of three ints below, and their count
    public static final int STEP_COUNT_OFFSET = 8;
    public static final int STEP_STRETCHES_OFFSET = 0;
    // rows [lo, hi) of the batch of a stream
    public static final int STRETCH_HI_OFFSET = 8;
    public static final int STRETCH_LO_OFFSET = 4;
    public static final int STRETCH_SIZE = 12;
    public static final int STRETCH_STREAM_OFFSET = 0;
    private static final MethodHandle CREATE_STREAMS = NativeCalls.bind("qdb_sort_create_streams", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_BYTE);
    private static final MethodHandle DESTROY_STREAMS = NativeCalls.bind("qdb_sort_destroy_streams", null, JAVA_LONG);
    private static final MethodHandle FEED_STREAM = NativeCalls.bind("qdb_sort_feed_stream", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle GATHER_FIXED = NativeCalls.bind("qdb_sort_gather_fixed", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle GATHER_VAR = NativeCalls.bind("qdb_sort_gather_var", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SIZE_OF_KEY = NativeCalls.bindGetter("qdb_sort_key_desc_size");
    private static final MethodHandle SIZE_OF_STRETCH = NativeCalls.bindGetter("qdb_sort_stretch_size");
    private static final MethodHandle SKIP_STREAMS = NativeCalls.bind("qdb_sort_skip_streams", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle STEP_STREAMS = NativeCalls.bind("qdb_sort_step_streams", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle VAR_SIZE = NativeCalls.bind("qdb_sort_var_size", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);

    private NativeSort() {
    }

    /**
     * The merge of {@code count} streams of batches, each in the order, descending with {@code isDesc}, of a column of
     * type {@code type}, into that order: of rows with equal values, those of an earlier stream go first.
     */
    public static long createStreams(long allocator, int type, int count, boolean isDesc) {
        try {
            return NativeCalls.check((long) CREATE_STREAMS.invokeExact(allocator, type, count, flag(isDesc)));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyStreams(long streams) {
        try {
            DESTROY_STREAMS.invokeExact(streams);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Gives the stream, all rows of whose last batch a step took, its next batch of {@code rows} rows: the descriptor at
     * {@code column} is that of its values. Returns the address of the error of a cell among them, or 0.
     */
    public static long feedStream(long streams, int stream, long column, int rows) {
        try {
            return NativeCalls.check((long) FEED_STREAM.invokeExact(streams, stream, column, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The size of a key as Rust lays it out, which {@link #KEY_SIZE} must equal.
     */
    public static long keySize() {
        try {
            return NativeCalls.check((long) SIZE_OF_KEY.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes the next rows of the merge, {@code maxRows} at most, and returns the address of their description, valid
     * until the next step. The step ends early with the last row that a stream has, and takes none when no stream has
     * any.
     */
    public static long stepStreams(long streams, int maxRows) {
        try {
            return NativeCalls.check((long) STEP_STREAMS.invokeExact(streams, maxRows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Skips up to {@code maxRows} merged rows without copying payload columns, writing each stream's updated
     * row cursor into {@code positions} ({@code streamCount} ints) and returning the number of rows skipped.
     */
    public static int skipStreams(long streams, int maxRows, long positions, int streamCount) {
        try {
            return (int) NativeCalls.check((long) SKIP_STREAMS.invokeExact(streams, maxRows, positions, streamCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Gathers a fixed-width column of {@code type} from {@code streamCount} descriptors at {@code descs} into
     * {@code dst} in the order computed by the last {@link #stepStreams}.
     */
    public static void gatherFixed(long streams, long descs, int streamCount, int type, long dst) {
        try {
            NativeCalls.check((long) GATHER_FIXED.invokeExact(streams, descs, streamCount, type, dst));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Computes the data byte length required for {@link #gatherVar} over the last {@link #stepStreams}.
     */
    public static long varSize(long streams, long descs, int streamCount, int varKind) {
        try {
            return NativeCalls.check((long) VAR_SIZE.invokeExact(streams, descs, streamCount, varKind));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Gathers a variable-width column ({@link #GATHER_VAR_VARCHAR}, {@link #GATHER_VAR_STRING}, or
     * {@link #GATHER_VAR_BINARY}) from {@code streamCount} descriptors into {@code dstAux}/{@code dstData}.
     */
    public static void gatherVar(
            long streams,
            long descs,
            int streamCount,
            int varKind,
            long dstAux,
            long dstData,
            long dstDataBaseOff
    ) {
        try {
            NativeCalls.check((long) GATHER_VAR.invokeExact(streams, descs, streamCount, varKind, dstAux, dstData, dstDataBaseOff));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The size of a stretch as Rust lays it out, which {@link #STRETCH_SIZE} must equal.
     */
    public static long stretchSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_STRETCH.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    private static byte flag(boolean isSet) {
        return (byte) (isSet ? 1 : 0);
    }
}
