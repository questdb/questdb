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
 * The buckets of the rows of a SAMPLE BY in the Rust engine, see {@code qdbr/src/kernel/sample_by}. A sampler, which is an
 * address, computes them for one driver, on a grid that Java describes once it knows the first row that has a timestamp.
 * {@link NativeFills} reads the same description.
 */
public final class NativeSampleBy {
    /**
     * How far the clock of the buckets runs ahead of UTC, without a time zone.
     */
    public static final int GRID_AHEAD_OFFSET = 16;
    /**
     * No bucket that a fill adds starts at this instant or after it.
     */
    public static final int GRID_END_OFFSET = 40;
    /**
     * The first bucket, which the rows before it fall into as well, or NULL for a grid that has none.
     */
    public static final int GRID_FIRST_OFFSET = 32;
    public static final int GRID_IS_NANO_OFFSET = 60;
    /**
     * The start of a bucket on the clock of the buckets, or NULL where the calendar has them start.
     */
    public static final int GRID_ORIGIN_OFFSET = 24;
    public static final int GRID_SIZE = 64;
    public static final int GRID_STRIDE_OFFSET = 48;
    public static final int GRID_UNIT_OFFSET = 56;
    /**
     * The address of the name of the time zone in UTF-8, or 0.
     */
    public static final int GRID_ZONE_OFFSET = 0;
    public static final int GRID_ZONE_SIZE_OFFSET = 8;
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_sample_by_create", JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_sample_by_destroy", null, JAVA_LONG);
    private static final MethodHandle FIRST_INSTANT = NativeCalls.bind("qdb_sample_by_first_instant", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle LAY_GRID = NativeCalls.bind("qdb_sample_by_lay_grid", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_sample_by_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_sample_by_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeSampleBy() {
    }

    /**
     * A sampler for timestamps of the type {@code type}. {@code isStrict}: the rows are to arrive in the order of their
     * buckets, see {@link #push}. {@code isFilled}: a FILL follows this SAMPLE BY, so leading NULL timestamps and
     * timestamps whose floored bucket starts below the representable range fail the query.
     */
    public static long create(int type, boolean isStrict, boolean isFilled, long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(type, isStrict ? 1 : 0, isFilled ? 1 : 0, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long sampler) {
        try {
            DESTROY.invokeExact(sampler);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the first timestamp of the {@code rowCount} rows of the column that is described at {@code column}, see
     * {@link NativeExpressions#COLUMN_DESC_SIZE}, to the address {@code instant}; false when all are NULL.
     */
    public static boolean hasFirstInstant(long sampler, long column, long rowCount, long instant) {
        try {
            return NativeCalls.check((long) FIRST_INSTANT.invokeExact(sampler, column, rowCount, instant)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Lays the grid that is described at {@code grid}, see {@link #GRID_SIZE}, for the rows that follow, before the first
     * one with a timestamp.
     */
    public static void layGrid(long sampler, long grid) {
        try {
            NativeCalls.check((long) LAY_GRID.invokeExact(sampler, grid));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the buckets of the next {@code rowCount} rows, whose timestamps {@code column} describes, to {@code buckets},
     * and returns 0, or the address of the error of the first timestamp that has one, see
     * {@link NativeExpressions#cellError}. A row whose bucket lies before that of an earlier one falls into the latter,
     * or fails the call of a strict sampler.
     */
    public static long push(long sampler, long column, long rowCount, long buckets) {
        try {
            return NativeCalls.check((long) PUSH.invokeExact(sampler, column, rowCount, buckets));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Resets {@code sampler} for the next execution while freeing up to {@code excess} idle bytes.
     */
    public static void renew(long sampler, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(sampler, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
