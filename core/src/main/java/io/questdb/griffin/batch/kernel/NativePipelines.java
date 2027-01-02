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
 * The calls of the Rust engine that take a batch through neighbouring steps of a pipeline, see
 * {@code qdbr/src/kernel/pipeline.rs}. The caller describes the steps for each call: {@link #STEP_SIZE} bytes a step.
 */
public final class NativePipelines {
    /**
     * Keeps the rows that pass a dynamic runtime filter on its key columns.
     */
    public static final int KIND_DYNAMIC_FILTER = 3;
    /**
     * Keeps the rows for which the BOOLEAN of a program holds.
     */
    public static final int KIND_FILTER = 0;
    /**
     * Counts the rows for which the BOOLEAN of a program holds without materializing row indices.
     */
    public static final int KIND_FILTER_COUNT = 4;
    /**
     * Pushes each intermediate batch directly into a {@code GroupDriver} inside the same call.
     */
    public static final int KIND_GROUP_PUSH = 5;
    /**
     * Joins the rows with those of a build.
     */
    public static final int KIND_PROBE = 2;
    /**
     * Returns columns of the input and values of a program.
     */
    public static final int KIND_PROJECT = 1;
    public static final int STEP_SIZE = 56;
    private static final MethodHandle BEGIN = NativeCalls.bind("qdb_pipeline_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG,
            JAVA_LONG, JAVA_LONG);
    private static final MethodHandle COPIER_COPY = NativeCalls.bind("qdb_row_copier_copy", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG,
            JAVA_LONG, JAVA_LONG);
    private static final MethodHandle COPIER_CREATE = NativeCalls.bind("qdb_row_copier_create", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle COPIER_DESTROY = NativeCalls.bind("qdb_row_copier_destroy", null, JAVA_LONG);
    private static final MethodHandle COPIER_RENEW = NativeCalls.bind("qdb_row_copier_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_pipeline_create", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_pipeline_destroy", null, JAVA_LONG);
    private static final MethodHandle GROUP_PUSHED_ROWS = NativeCalls.bindGetter("qdb_pipeline_group_pushed_rows", JAVA_LONG);
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_pipeline_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG,
            JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_pipeline_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SIZE_OF_STEP = NativeCalls.bindGetter("qdb_pipeline_step_size");

    private NativePipelines() {
    }

    /**
     * Takes a batch, whose columns stay where they are until the caller has read the output of the call that ends the
     * batch. {@code batchBytes}: the values that a projection computes for a batch are to take so many bytes at most, or
     * as many as they need for 0. {@code isFirst}: the batch is the first one of an execution.
     */
    public static void begin(long pipeline, long columns, int columnCount, int rowCount, int stepCount, long batchBytes, boolean isFirst) {
        try {
            NativeCalls.check((long) BEGIN.invokeExact(pipeline, columns, (long) columnCount, (long) rowCount, (long) stepCount, batchBytes, isFirst ? 1L : 0L));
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

    public static void destroy(long pipeline) {
        try {
            DESTROY.invokeExact(pipeline);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Total rows pushed into a trailing {@link #KIND_GROUP_PUSH} step during the current input batch.
     */
    public static long groupPushedRows(long pipeline) {
        try {
            return NativeCalls.check((long) GROUP_PUSHED_ROWS.invokeExact(pipeline));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows of the last step to {@code batch}, see {@link NativeRowBatch}, and returns the progress.
     * {@code isKept}: the caller may keep the rows past the next call. It has enough with {@code enoughRows} rows: a filter
     * or a probe whose rows reach it one for one looks no further once it has them.
     */
    public static int next(long pipeline, long steps, int stepCount, boolean isKept, long enoughRows, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT.invokeExact(pipeline, steps, (long) stepCount, isKept ? 1L : 0L, enoughRows, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the execution of {@code pipeline}, which keeps its memory for the next one but for {@code excess} bytes, or all
     * that it has.
     */
    public static void renew(long pipeline, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(pipeline, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Copies {@code rowCount} rows of the {@code columnCount} columns described at {@code columns} into {@code batch}
     * if their copied bytes fit within {@code maxBytes}. Returns true when copied, false when skipped (budget exceeded,
     * non-copyable column, cell error, or OOM).
     */
    public static boolean copyBounded(long copier, long columns, int columnCount, int rowCount, long maxBytes, long batch) {
        try {
            return NativeCalls.check((long) COPIER_COPY.invokeExact(copier, columns, (long) columnCount, (long) rowCount, maxBytes, batch)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createRowCopier(long allocator) {
        try {
            return NativeCalls.check((long) COPIER_CREATE.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyRowCopier(long copier) {
        try {
            COPIER_DESTROY.invokeExact(copier);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewRowCopier(long copier, long excess) {
        try {
            NativeCalls.check((long) COPIER_RENEW.invokeExact(copier, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long stepSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_STEP.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
