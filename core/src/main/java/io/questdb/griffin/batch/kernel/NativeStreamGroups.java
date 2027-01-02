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
 * The GROUP BY of the Rust engine for rows that arrive in the order of a key, see {@code qdbr/src/kernel/group/stream.rs}:
 * every object is an address. The rows with one value of that key are a bucket, whose groups go out once the next bucket
 * begins. The drivers read morsels of the input, and bring the buckets together that a boundary of morsels cuts: the
 * output of the morsels one after another, then that of {@link #seal}, has the order of the input. What a specification
 * makes may outlive it; a grouping outlives its drivers.
 */
public final class NativeStreamGroups {
    private static final MethodHandle BEGIN = NativeCalls.bind("qdb_stream_group_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle COMPUTE_KEY = NativeCalls.bind("qdb_stream_group_compute_key", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_stream_group_create", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_DRIVER = NativeCalls.bind("qdb_stream_group_create_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPEC = NativeCalls.bind("qdb_stream_group_create_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_stream_group_destroy", null, JAVA_LONG);
    private static final MethodHandle DESTROY_DRIVER = NativeCalls.bind("qdb_stream_group_destroy_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPEC = NativeCalls.bind("qdb_stream_group_destroy_spec", null, JAVA_LONG);
    private static final MethodHandle DRAIN_BEFORE_ERROR = NativeCalls.bind("qdb_stream_group_drain_before_error", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle END = NativeCalls.bindGetter("qdb_stream_group_end", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle LEAVE = NativeCalls.bind("qdb_stream_group_leave", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_stream_group_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_stream_group_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_stream_group_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_DRIVER = NativeCalls.bind("qdb_stream_group_renew_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SAMPLE_KEY = NativeCalls.bind("qdb_stream_group_sample_key", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SEAL = NativeCalls.bind("qdb_stream_group_seal", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeStreamGroups() {
    }

    /**
     * The rows that follow are those of morsel {@code morsel}. The morsels have numbers from 0 on in the order of the input,
     * and a driver begins and ends each of them, also one without a row.
     */
    public static void begin(long driver, long morsel) {
        try {
            NativeCalls.check((long) BEGIN.invokeExact(driver, morsel));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Has {@code driver} compute the key which orders the rows with {@code state}, the state of its expression, from the
     * column that the specification has for the key. Without this call, that column is the key. The state stays open for the
     * execution, and the next one has another.
     */
    public static void computeKey(long driver, long state) {
        try {
            NativeCalls.check((long) COMPUTE_KEY.invokeExact(driver, state));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * What the drivers of an execution share.
     */
    public static long create(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A driver, which writes batches that name no dictionary for their SYMBOL columns.
     */
    public static long createDriver(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_DRIVER.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The specification that the {@link NativeGroups#SPEC_SIZE description} asks for, which the call reads.
     */
    public static long createSpec(long description, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPEC.invokeExact(description, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long grouping) {
        try {
            DESTROY.invokeExact(grouping);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyDriver(long driver) {
        try {
            DESTROY_DRIVER.invokeExact(driver);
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
     * Drains already-complete groups before an upstream row error, closing any earlier different bucket from the
     * previous morsel without closing this morsel's open bucket.
     */
    public static int drainBeforeError(long driver, long grouping, long batch) {
        try {
            return (int) NativeCalls.check((long) DRAIN_BEFORE_ERROR.invokeExact(driver, grouping, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the morsel, whose last output {@link #next} returns. {@code nextMorsel}: the number of the morsel behind the rows of
     * this one, which may be those of several, or 0 when it has all rows of the input, so its last bucket is complete, and there
     * is no {@link #seal}.
     */
    public static void end(long driver, long nextMorsel) {
        try {
            NativeCalls.check((long) END.invokeExact(driver, nextMorsel));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the rows of the first morsels, up to the one with the number {@code nextMorsel}, which {@code driver} read as those
     * of one morsel, before any driver begins that one. The groups that are complete are out, see {@link #next}, and there is no
     * further output.
     */
    public static void leave(long driver, long grouping, long nextMorsel) {
        try {
            NativeCalls.check((long) LEAVE.invokeExact(driver, grouping, nextMorsel));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next output to {@code batch}, see {@link NativeRowBatch}, and returns the progress. While the morsel has
     * rows, the output are the groups that are complete.
     */
    public static int next(long driver, long grouping, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT.invokeExact(driver, grouping, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Adds the rows that the {@link NativeGroups#INPUT_SIZE description} at {@code input} names to the morsel, writes output
     * that they complete to {@code batch}, and returns the progress. While there is more output, the next call has the same
     * input, of which the driver may have rows to read. With {@code isFullBatch}, fills outputs up to a full batch without
     * ramping from one group.
     */
    public static int push(long driver, long grouping, long input, long batch, boolean isFullBatch) {
        try {
            return (int) NativeCalls.check((long) PUSH.invokeExact(driver, grouping, input, batch, isFullBatch ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes {@code grouping} as it was when it was new, for another execution. It keeps its memory, but for {@code excess}
     * bytes, or all that it has. {@link #renewDriver} does the same for each of its drivers then.
     */
    public static void renew(long grouping, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(grouping, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewDriver(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_DRIVER.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * As {@link #computeKey}, for a key that is the bucket which {@code sampler}, see {@link NativeSampleBy}, has for the
     * timestamp of a row. The sampler has the grid of the rows before the first one of them that has a timestamp.
     */
    public static void sampleKey(long driver, long sampler) {
        try {
            NativeCalls.check((long) SAMPLE_KEY.invokeExact(driver, sampler));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input, once the drivers ended all of its {@code morselCount} morsels: one of them then returns the last bucket
     * from {@link #next}.
     */
    public static void seal(long driver, long grouping, long morselCount) {
        try {
            NativeCalls.check((long) SEAL.invokeExact(driver, grouping, morselCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
