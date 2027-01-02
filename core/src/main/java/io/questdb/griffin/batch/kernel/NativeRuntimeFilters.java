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
 * FFM bindings to the Rust SIMD dynamic runtime filter kernel ({@code qdbr/src/kernel/runtime_filter/ffi.rs}).
 * <p>
 * Every struct layout constant matches the corresponding Rust {@code assert_layout!} declaration byte-for-byte.
 */
public final class NativeRuntimeFilters {
    // FilterState integer codes
    public static final int STATE_UNBUILT = 0;
    public static final int STATE_EMPTY = 1;
    public static final int STATE_READY = 2;
    public static final int STATE_MINMAX_ONLY = 3;
    public static final int STATE_BYPASSED = 4;

    // Bypass reason codes written to RfStatsDesc.bypass_reason
    public static final int BYPASS_REASON_NONE = 0;
    public static final int BYPASS_REASON_CARDINALITY = 1;
    public static final int BYPASS_REASON_COST = 2;

    // Bit flags for qdb_rf_set_build_hints
    public static final int BUILD_HINT_UNFILTERED = 1;
    public static final int BUILD_HINT_HAS_PRUNING = 1 << 1;
    public static final int BUILD_HINT_MINMAX_ONLY = 1 << 2;

    // MinMaxKind integer codes
    public static final int MINMAX_KIND_NONE = 0;
    public static final int MINMAX_KIND_SIGNED64 = 1;
    public static final int MINMAX_KIND_UNSIGNED32 = 2;
    public static final int MINMAX_KIND_FLOAT64 = 3;
    public static final int MINMAX_KIND_SIGNED128 = 4;
    public static final int MINMAX_KIND_UNSIGNED128 = 5;
    public static final int MINMAX_KIND_SIGNED256 = 6;
    public static final int MINMAX_KIND_TEXT_PREFIX = 7;

    // RfMinMaxDesc flags for Float64
    public static final int FLOAT_FLAG_HAS_FINITE = 1;
    public static final int FLOAT_FLAG_HAS_NEG_INF = 1 << 1;
    public static final int FLOAT_FLAG_HAS_POS_INF = 1 << 2;

    // RfMinMaxDesc flags for TextPrefix
    public static final int TEXT_FLAG_MIN_TRUNCATED = 1;
    public static final int TEXT_FLAG_MAX_TRUNCATED = 1 << 1;
    public static final int MAX_TEXT_PREFIX = 64;

    // RfKeyDesc layout (8 bytes)
    public static final int KEY_DESC_SIZE = 8;
    public static final int KEY_DESC_TYPE_OFFSET = 0;
    public static final int KEY_DESC_IS_NULL_EQUAL_OFFSET = 4;

    // RfStatsDesc layout (56 bytes)
    public static final int STATS_STATE_OFFSET = 0;
    public static final int STATS_HAS_NULL_OFFSET = 4;
    public static final int STATS_HAS_MINMAX_OFFSET = 8;
    public static final int STATS_EXACT_VALUE_COUNT_OFFSET = 12;
    public static final int STATS_BUILD_ROWS_OFFSET = 16;
    public static final int STATS_DISTINCT_KEYS_OFFSET = 24;
    public static final int STATS_BLOOM_BYTES_OFFSET = 32;
    public static final int STATS_BITSET_BYTES_OFFSET = 40;
    public static final int STATS_HAS_NON_NULL_OFFSET = 48;
    public static final int STATS_BYPASS_REASON_OFFSET = 52;

    // RfMinMaxDesc layout (216 bytes)
    public static final int MINMAX_KIND_OFFSET = 0;
    public static final int MINMAX_FLAGS_OFFSET = 8;
    public static final int MINMAX_MIN_LEN_OFFSET = 12;
    public static final int MINMAX_MAX_LEN_OFFSET = 16;
    public static final int MINMAX_MIN_WORDS_OFFSET = 24;
    public static final int MINMAX_MAX_WORDS_OFFSET = 56;
    public static final int MINMAX_MIN_PREFIX_OFFSET = 88;
    public static final int MINMAX_MAX_PREFIX_OFFSET = 152;

    // RfExactValuesDesc layout (40 bytes)
    public static final int EXACT_VALUE_WIDTH_OFFSET = 4;
    public static final int EXACT_DATA_OFFSET = 8;
    public static final int EXACT_OFFSETS_OFFSET = 24;

    private static final MethodHandle ATTACH_TO_JOIN = NativeCalls.bind(
            "qdb_rf_attach_to_join", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT
    );
    private static final MethodHandle CREATE = NativeCalls.bind(
            "qdb_rf_create", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG
    );
    private static final MethodHandle CREATE_PROBE_SCRATCH = NativeCalls.bind(
            "qdb_rf_create_probe_scratch", JAVA_LONG, JAVA_LONG
    );
    private static final MethodHandle DESTROY_PROBE_SCRATCH = NativeCalls.bind(
            "qdb_rf_destroy_probe_scratch", null, JAVA_LONG
    );
    private static final MethodHandle EXACT_VALUES = NativeCalls.bindGetter(
            "qdb_rf_exact_values", JAVA_LONG, JAVA_LONG
    );
    private static final MethodHandle FREE = NativeCalls.bind(
            "qdb_rf_free", null, JAVA_LONG
    );
    private static final MethodHandle MINMAX = NativeCalls.bindGetter(
            "qdb_rf_minmax", JAVA_LONG, JAVA_LONG
    );
    private static final MethodHandle PROBE = NativeCalls.bind(
            "qdb_rf_probe",
            JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG
    );
    private static final MethodHandle RENEW = NativeCalls.bind(
            "qdb_rf_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG
    );
    private static final MethodHandle RENEW_PROBE_SCRATCH = NativeCalls.bind(
            "qdb_rf_renew_probe_scratch", JAVA_LONG, JAVA_LONG, JAVA_LONG
    );
    private static final MethodHandle SET_BUILD_HINTS = NativeCalls.bindGetter(
            "qdb_rf_set_build_hints", JAVA_LONG, JAVA_LONG, JAVA_INT
    );
    private static final MethodHandle SET_BYPASSED = NativeCalls.bindGetter(
            "qdb_rf_set_bypassed", JAVA_LONG
    );
    private static final MethodHandle SET_EMPTY = NativeCalls.bind(
            "qdb_rf_set_empty", JAVA_LONG, JAVA_LONG
    );
    private static final MethodHandle STATE = NativeCalls.bindGetter(
            "qdb_rf_state", JAVA_LONG
    );
    private static final MethodHandle STATS = NativeCalls.bindGetter(
            "qdb_rf_stats", JAVA_LONG, JAVA_LONG
    );

    private NativeRuntimeFilters() {
    }

    public static void attachToJoin(long build, long rf, long keyIndices, int keyCount) {
        try {
            NativeCalls.check((long) ATTACH_TO_JOIN.invokeExact(build, rf, keyIndices, keyCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long create(long keyDescs, int keyCount, long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(keyDescs, keyCount, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createProbeScratch(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_PROBE_SCRATCH.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyProbeScratch(long scratch) {
        try {
            DESTROY_PROBE_SCRATCH.invokeExact(scratch);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int exactValues(long rf, long outDesc) {
        try {
            return (int) NativeCalls.check((long) EXACT_VALUES.invokeExact(rf, outDesc));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void free(long rf) {
        try {
            FREE.invokeExact(rf);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static boolean minmax(long rf, long outDesc) {
        try {
            return NativeCalls.check((long) MINMAX.invokeExact(rf, outDesc)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int probe(
            long rf,
            long columns,
            int columnCount,
            long keyColumns,
            int keyCount,
            int rows,
            long inputSelection,
            int inputSelectionCount,
            long outSelection,
            int outCapacity,
            long scratch
    ) {
        try {
            return (int) NativeCalls.check((long) PROBE.invokeExact(
                    rf,
                    columns,
                    columnCount,
                    keyColumns,
                    keyCount,
                    rows,
                    inputSelection,
                    inputSelectionCount,
                    outSelection,
                    outCapacity,
                    scratch
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renew(long rf, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(rf, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewProbeScratch(long scratch, long excess) {
        try {
            NativeCalls.check((long) RENEW_PROBE_SCRATCH.invokeExact(scratch, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void setBuildHints(long rf, long probeRowBound, int flags) {
        try {
            NativeCalls.check((long) SET_BUILD_HINTS.invokeExact(rf, probeRowBound, flags));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void setBypassed(long rf) {
        try {
            NativeCalls.check((long) SET_BYPASSED.invokeExact(rf));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void setEmpty(long rf) {
        try {
            NativeCalls.check((long) SET_EMPTY.invokeExact(rf));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int state(long rf) {
        try {
            return (int) NativeCalls.check((long) STATE.invokeExact(rf));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void stats(long rf, long outDesc) {
        try {
            NativeCalls.check((long) STATS.invokeExact(rf, outDesc));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
