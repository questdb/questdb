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
 * The key set of the SEMI and ANTI joins of the batch engine, which qdbr's key-set kernel builds in parallel and probes
 * concurrently: an unchained hash table, or a dense layout over a compact range of integer keys. Keys are opaque bytes,
 * so a NULL key matches a NULL key, the batch engine's join-key semantics. Java schedules every call, and every address
 * is a native address Rust reads only during the call. A set holds one of three contents:
 * <ul>
 * <li>KEYS, from {@link #create}: the distinct keys, for a step whose probe a row's key alone decides, which
 * {@link #probe} looks up;</li>
 * <li>ROWS, from {@link #createRows}: each build row's key and an opaque 8-byte reference of the row, for a step whose
 * ON residual Java evaluates over the candidate pairs {@link #probeRows} emits;</li>
 * <li>SUMMARY, from {@link #createSummary}: per distinct key a summary of the values of one build column, for a step
 * whose ON residual is the single comparison {@code build_value OP probe_value}, which {@link #probeSummary} decides for
 * each probe row from its key's summary alone.</li>
 * </ul>
 * Lifecycle: create, then {@link #createLane} once per build lane; each lane's driver calls {@link #collect} (KEYS) or
 * {@link #collectPayload} (ROWS, SUMMARY) on it alone. After every driver finished, {@link #finalizePartition} runs
 * once per partition, concurrently on distinct partitions, each with the same lanes, which nothing collects into or
 * destroys until every finalize returned. Then {@link #destroyLane} every lane, probe from any number of threads, and
 * {@link #destroy} after the last probe. A failed call throws a {@code CairoException}, flagged out of memory when the
 * allocator refused; a call for another content than the set's fails.
 * <p>
 * A key batch is a {@link #KEY_BATCH_SIZE}-byte descriptor of native memory: a fixed key {@code k} is the
 * {@code width} bytes at {@code keys + k * width}; a variable-width key {@code k} the bytes from
 * {@code keys + offsets[k]} to {@code keys + offsets[k + 1]}. Row {@code i} reads key {@code rows[i]}, or key
 * {@code i} without rows. The payload or the probe values of the batch's rows are a key batch of fixed-width values, with
 * as many rows and a row mapping of its own.
 */
public final class NativeKeySet {
    // a key batch: the address of the key bytes, of the u32 offsets of variable-width keys (0 for fixed keys), of the
    // i32 row mapping (0 without), the rows, the key width (0 for variable-width keys), the keys the batch addresses
    // the contents of a set, see create, createRows and createSummary
    public static final int CONTENT_KEYS = 0;
    public static final int CONTENT_ROWS = 1;
    public static final int CONTENT_SUMMARY = 2;
    public static final int KEY_BATCH_COUNT_OFFSET = 24;
    public static final int KEY_BATCH_KEYS_OFFSET = 0;
    public static final int KEY_BATCH_KEY_COUNT_OFFSET = 32;
    public static final int KEY_BATCH_OFFSETS_OFFSET = 8;
    public static final int KEY_BATCH_ROWS_OFFSET = 16;
    public static final int KEY_BATCH_SIZE = 40;
    public static final int KEY_BATCH_WIDTH_OFFSET = 28;
    // keys compared as bytes only
    public static final int KEY_KIND_BYTES = 0;
    // keys of 1, 2, 4 or 8 bytes the set may also read as little-endian signed integers to find their range
    public static final int KEY_KIND_INTEGER = 1;
    // the widest fixed key, wider keys are variable-width keys of a fixed size
    public static final int MAX_KEY_WIDTH = 64;
    public static final int MODE_ANTI = 1;
    public static final int MODE_SEMI = 0;
    // the comparisons of a SUMMARY set, build_value OP probe_value, of Numbers.lessThan's semantics: <> reads NULL as
    // an ordinary value, < and > fail when either side is NULL, <= and >= hold for two NULLs and fail for one
    public static final int OP_GE = 4;
    public static final int OP_GT = 3;
    public static final int OP_LE = 2;
    public static final int OP_LT = 1;
    public static final int OP_NE = 0;
    public static final int REPRESENTATION_DENSE = 1;
    public static final int REPRESENTATION_UNCHAINED = 0;
    public static final int REPRESENTATION_UNDECIDED = -1;
    // a row cursor of probeRows: the probe row it resumes at, an int, and the kernel's place among its candidates
    public static final int ROW_CURSOR_ROW_OFFSET = 0;
    public static final int ROW_CURSOR_SIZE = 16;
    private static final MethodHandle COLLECT = NativeCalls.bind("qdb_key_set_collect", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle COLLECT_PAYLOAD = NativeCalls.bind("qdb_key_set_collect_payload", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_key_set_create", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_LANE = NativeCalls.bind("qdb_key_set_create_lane", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_ROWS = NativeCalls.bind("qdb_key_set_create_rows", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_SUMMARY = NativeCalls.bind("qdb_key_set_create_summary", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_BYTE);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_key_set_destroy", null, JAVA_LONG);
    private static final MethodHandle DESTROY_LANE = NativeCalls.bind("qdb_key_set_destroy_lane", null, JAVA_LONG);
    private static final MethodHandle DISTINCT_COUNT = NativeCalls.bindGetter("qdb_key_set_distinct_count", JAVA_LONG);
    private static final MethodHandle FINALIZE_PARTITION = NativeCalls.bind("qdb_key_set_finalize_partition", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle MAX_BUILD_BYTES = NativeCalls.bind("qdb_key_set_max_build_bytes", JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle MEMORY_USED = NativeCalls.bindGetter("qdb_key_set_memory_used", JAVA_LONG);
    private static final MethodHandle PARTITION_COUNT = NativeCalls.bindGetter("qdb_key_set_partition_count", JAVA_LONG);
    private static final MethodHandle PROBE = NativeCalls.bind("qdb_key_set_probe", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle PROBE_ROWS = NativeCalls.bind("qdb_key_set_probe_rows", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle PROBE_SUMMARY = NativeCalls.bind("qdb_key_set_probe_summary", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle REPRESENTATION = NativeCalls.bindGetter("qdb_key_set_representation", JAVA_LONG);
    private static final MethodHandle SIZE_OF_KEY_BATCH = NativeCalls.bindGetter("qdb_key_set_key_batch_size");
    private static final MethodHandle SIZE_OF_ROW_CURSOR = NativeCalls.bindGetter("qdb_key_set_row_cursor_size");

    private NativeKeySet() {
    }

    /**
     * Collects the keys of the batch at {@code keyBatch} into the lane of a KEYS set.
     */
    public static void collect(long lane, long keyBatch) {
        try {
            NativeCalls.check((long) COLLECT.invokeExact(lane, keyBatch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Collects the keys of the batch at {@code keyBatch} into the lane of a ROWS or SUMMARY set, each row's with the
     * row's payload in the batch at {@code payloadBatch}: an 8-byte row reference of a ROWS set, a value of the width of
     * a SUMMARY set's values.
     */
    public static void collectPayload(long lane, long keyBatch, long payloadBatch) {
        try {
            NativeCalls.check((long) COLLECT_PAYLOAD.invokeExact(lane, keyBatch, payloadBatch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A key set of keys {@code keyWidth} bytes wide, 1 to {@link #MAX_KEY_WIDTH}, or 0 for variable-width keys, of
     * {@code keyKind}, that allocates through the {@code QdbAllocator} at {@code allocator}. {@code estimatedKeys}, the
     * build rows the caller expects, and {@code laneCount} fix its partitions.
     * <p>
     */
    public static long create(long allocator, int keyWidth, int keyKind, long estimatedKeys, int laneCount) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(allocator, keyWidth, keyKind, estimatedKeys, laneCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createLane(long keySet) {
        try {
            return NativeCalls.check((long) CREATE_LANE.invokeExact(keySet));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A ROWS set, see {@link #create} for the arguments; {@code estimatedRows} counts build rows, duplicate keys
     * included.
     */
    public static long createRows(long allocator, int keyWidth, int keyKind, long estimatedRows, int laneCount) {
        try {
            return NativeCalls.check((long) CREATE_ROWS.invokeExact(allocator, keyWidth, keyKind, estimatedRows, laneCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A SUMMARY set, see {@link #create} for the first arguments, of the comparison {@code op}, one of the
     * {@code OP_} constants, over values {@code valueWidth} bytes wide, 1, 2, 4 or 8, little-endian signed integers
     * whose smallest value is NULL with {@code valueHasNull}.
     */
    public static long createSummary(long allocator, int keyWidth, int keyKind, long estimatedKeys, int laneCount, int op, int valueWidth,
                                            boolean valueHasNull) {
        try {
            return NativeCalls.check((long) CREATE_SUMMARY.invokeExact(allocator, keyWidth, keyKind, estimatedKeys, laneCount, op, valueWidth, (byte) (valueHasNull ? 1 : 0)));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long keySet) {
        try {
            DESTROY.invokeExact(keySet);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyLane(long lane) {
        try {
            DESTROY_LANE.invokeExact(lane);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The distinct keys of a KEYS or SUMMARY set, the rows of a ROWS set.
     */
    public static long distinctCount(long keySet) {
        try {
            return NativeCalls.check((long) DISTINCT_COUNT.invokeExact(keySet));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Finalizes partition {@code partition} from the {@code laneCount} lanes whose addresses the 8-byte words at
     * {@code lanes} hold, and frees what they collected for it. A call that fails leaves the partition to another call.
     */
    public static void finalizePartition(long keySet, int partition, long lanes, int laneCount) {
        try {
            NativeCalls.check((long) FINALIZE_PARTITION.invokeExact(keySet, partition, lanes, laneCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The size of a key batch descriptor as Rust lays it out, which {@link #KEY_BATCH_SIZE} must equal.
     */
    public static long keyBatchSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_KEY_BATCH.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes a build of {@code rows} rows takes at most, its lanes and its set of {@code content}, one of the
     * {@code CONTENT_} constants, over keys {@code keyWidth} bytes wide, 1 to {@link #MAX_KEY_WIDTH}, while
     * {@code laneCount} drivers collect them and then finalize the set as concurrently, for keys whose hashes spread over
     * the partitions.
     */
    public static long maxBuildBytes(int content, int keyWidth, long rows, int laneCount) {
        try {
            return NativeCalls.check((long) MAX_BUILD_BYTES.invokeExact(content, keyWidth, rows, laneCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long memoryUsed(long keySet) {
        try {
            return NativeCalls.check((long) MEMORY_USED.invokeExact(keySet));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int partitionCount(long keySet) {
        try {
            return (int) NativeCalls.check((long) PARTITION_COUNT.invokeExact(keySet));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes to the ints at {@code out}, room for every row of the batch, the rows of the batch at {@code keyBatch}
     * whose key the set holds, in {@link #MODE_SEMI}, or does not hold, in {@link #MODE_ANTI}, in ascending order, and
     * returns their count.
     */
    public static int probe(long keySet, long keyBatch, int mode, long out) {
        try {
            return (int) NativeCalls.check((long) PROBE.invokeExact(keySet, keyBatch, mode, out));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes up to {@code capacity} candidate pairs of a ROWS set, rows ascending: to the ints at {@code outRows} a row
     * of the batch at {@code keyBatch}, and to the longs at {@code outRefs} the reference of a build row of the same
     * key, and returns their count. The {@link #ROW_CURSOR_SIZE}-byte cursor at {@code cursor}, zero before the first
     * call of a batch, records where the next call resumes; the batch is finished when the cursor's row reaches the
     * batch's rows, or a call returns fewer than {@code capacity} pairs. A set bit {@code r % 64} of the long
     * {@code r / 64} at {@code done}, which the caller sets between calls, tells that row {@code r} is decided, for
     * which the probe emits no further pair.
     */
    public static int probeRows(long keySet, long keyBatch, long cursor, long done, long outRows, long outRefs, int capacity) {
        try {
            return (int) NativeCalls.check((long) PROBE_ROWS.invokeExact(keySet, keyBatch, cursor, done, outRows, outRefs, capacity));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes to the ints at {@code out}, room for every row of the batch, the rows of the batch at {@code keyBatch} for
     * which some build row of the key passes {@code build_value OP probe_value}, in {@link #MODE_SEMI}, or none does,
     * in {@link #MODE_ANTI}, in ascending order, and returns their count; the batch at {@code valueBatch} holds the
     * rows' probe values, of the set's value width.
     */
    public static int probeSummary(long keySet, long keyBatch, long valueBatch, int mode, long out) {
        try {
            return (int) NativeCalls.check((long) PROBE_SUMMARY.invokeExact(keySet, keyBatch, valueBatch, mode, out));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int representation(long keySet) {
        try {
            return (int) NativeCalls.check((long) REPRESENTATION.invokeExact(keySet));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The size of a row cursor as Rust lays it out, which {@link #ROW_CURSOR_SIZE} must equal.
     */
    public static long rowCursorSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_ROW_CURSOR.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
