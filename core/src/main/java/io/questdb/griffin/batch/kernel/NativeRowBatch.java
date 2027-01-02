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

import io.questdb.std.Unsafe;

import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The batch that the operators of the Rust engine return rows in, see {@code qdbr/src/kernel/row_store/batch.rs}, and
 * what a call that works through its input piece by piece left, see {@code progress.rs}. A batch is an address, at which
 * its description stands. It owns the values that the operator computed and the rows it picked, and points at the
 * columns of the operator's input, at its state and at dictionaries for the rest. Any operator may write any batch, one
 * after another; a call that writes it ends what it held, but for that of a {@link NativeRowFetch} which adds columns.
 */
public final class NativeRowBatch {
    public static final int DESC_SIZE = 56;
    /**
     * No further input changes the result: the input ends here. There may be output.
     */
    public static final int PROGRESS_DONE_EARLY = 5;
    /**
     * The caller evaluates an expression that the kernel cannot, and passes the result on before it calls again.
     */
    public static final int PROGRESS_EVALUATE = 3;
    /**
     * A cell failed, and the batch is done; the kernel tells which.
     */
    public static final int PROGRESS_FAILED = 4;
    /**
     * There is output, and more to do: call again.
     */
    public static final int PROGRESS_HAS_OUTPUT = 1;
    /**
     * The batch or the part is done: begin another one. There may be output.
     */
    public static final int PROGRESS_NEEDS_INPUT = 0;
    /**
     * The work of a call is bounded, and this one gave no output: call again.
     */
    public static final int PROGRESS_NOT_DONE = 2;
    private static final int ALLOCATED_OFFSET = 32;
    private static final MethodHandle CLEAR = NativeCalls.bind("qdb_batch_clear", JAVA_LONG, JAVA_LONG);
    private static final int COLUMNS_OFFSET = 8;
    private static final int COLUMN_COUNT_OFFSET = 16;
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_batch_create", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_batch_destroy", null, JAVA_LONG);
    private static final int FAILURE_OFFSET = 24;
    private static final int HELD_OFFSET = 48;
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_batch_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final int ROWS_OFFSET = 0;
    private static final MethodHandle SIZE_OF_DESC = NativeCalls.bindGetter("qdb_batch_desc_size");
    private static final int WRITTEN_OFFSET = 40;

    private NativeRowBatch() {
    }

    /**
     * The bytes the batch allocated.
     */
    public static long allocatedBytes(long batch) {
        return Unsafe.getLong(batch + ALLOCATED_OFFSET);
    }

    /**
     * Has the batch let go of the memory of others that it holds for its columns, which no one reads any more.
     */
    public static void clearHeld(long batch) {
        if (Unsafe.getLong(batch + HELD_OFFSET) != 0) {
            try {
                NativeCalls.check((long) CLEAR.invokeExact(batch));
            } catch (Throwable th) {
                throw NativeCalls.rethrow(th);
            }
        }
    }

    /**
     * The address of the {@link NativeExpressions#COLUMN_DESC_SIZE description} of column {@code index}, which the next
     * call that writes the batch may move.
     */
    public static long column(long batch, int index) {
        return Unsafe.getLong(batch + COLUMNS_OFFSET) + (long) index * NativeExpressions.COLUMN_DESC_SIZE;
    }

    public static int columnCount(long batch) {
        return (int) Unsafe.getLong(batch + COLUMN_COUNT_OFFSET);
    }

    /**
     * Makes an empty batch, which takes its memory from {@code allocator}.
     */
    public static long create(long allocator) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long descSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long batch) {
        try {
            DESTROY.invokeExact(batch);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error that ended the input behind the rows, see {@link NativeExpressions#cellError}, or 0.
     */
    public static long failure(long batch) {
        return Unsafe.getLong(batch + FAILURE_OFFSET);
    }

    /**
     * Forgets the rows of {@code batch}, which keeps its memory but for {@code excess} bytes, or all that it has.
     */
    public static void renew(long batch, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(batch, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int rowCount(long batch) {
        return (int) Unsafe.getLong(batch + ROWS_OFFSET);
    }

    /**
     * The bytes the rows take of those the batch allocated.
     */
    public static long writtenBytes(long batch) {
        return Unsafe.getLong(batch + WRITTEN_OFFSET);
    }
}
