/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
 * The LATEST ON of the Rust engine, see {@code qdbr/src/kernel/latest}. The drivers push their rows, each keeps the
 * latest row of the keys it meets, and they merge these in rounds; then any threads read the parts of the output, which
 * follow each other.
 */
public final class NativeLatestOn {
    /**
     * The number of the frame whose rows a read of an index looks for, greater for an older frame.
     */
    public static final int INDEX_FRAME_OFFSET = 88;
    /**
     * The row behind the last one of the frame in its partition.
     */
    public static final int INDEX_END_ROW_OFFSET = 56;
    /**
     * By key the number of the newest frame that has a row of it, or {@link Integer#MAX_VALUE}, INTs that threads share.
     */
    public static final int INDEX_FOUND_OFFSET = 72;
    /**
     * The address of the keys of the index, INTs, 0 for NULL, and their number.
     */
    public static final int INDEX_KEYS_OFFSET = 64;
    public static final int INDEX_KEY_COUNT_OFFSET = 80;
    /**
     * The keys that no frame had a row of until the read found one.
     */
    public static final int INDEX_NEW_KEYS_OFFSET = 120;
    /**
     * The keys that the read got through: it ends before the others where a writer is about to change one.
     */
    public static final int INDEX_READ_KEYS_OFFSET = 104;
    public static final int INDEX_READ_ROWS_OFFSET = 112;
    /**
     * The address for the rows that the read finds, INTs, with room for one of each key.
     */
    public static final int INDEX_ROWS_OFFSET = 96;
    /**
     * Starts with the bitmap index of the partition, see {@code BitmapSnapshot}.
     */
    public static final int INDEX_SIZE = 128;
    public static final int INPUT_COLUMNS_OFFSET = 0;
    public static final int INPUT_COLUMN_COUNT_OFFSET = 8;
    /**
     * The order token of the first row, those of the others count up from it.
     */
    public static final int INPUT_FIRST_TOKEN_OFFSET = 24;
    /**
     * The address of the description of the ids of the rows, see {@link NativeExpressions#COLUMN_LAYOUT_ROW_ID}, or 0.
     */
    public static final int INPUT_IDS_OFFSET = 32;
    public static final int INPUT_ROWS_OFFSET = 16;
    public static final int INPUT_SIZE = 40;
    public static final int KEYS_COLUMN_COUNT_OFFSET = 8;
    /**
     * How many keys the input has, or more. The input ends, and the output is cut, at as many, the newest ones.
     */
    public static final int KEYS_COUNT_OFFSET = 16;
    /**
     * Whether the listed symbols are those that the query leaves out, rather than the only ones it asks for.
     */
    public static final int KEYS_IS_EXCLUDED_OFFSET = 40;
    /**
     * The address of the listed symbols, INTs, or 0 without a list.
     */
    public static final int KEYS_LISTED_OFFSET = 24;
    public static final int KEYS_LISTED_COUNT_OFFSET = 32;
    public static final int KEYS_SIZE = 48;
    /**
     * The address of the number of symbols of each key column, INTs.
     */
    public static final int KEYS_SYMBOLS_OFFSET = 0;
    /**
     * The latest row of a key is the first one, as the input comes newest first.
     */
    public static final int NEWNESS_FIRST = 2;
    /**
     * It is the last one, as the input comes oldest first.
     */
    public static final int NEWNESS_LAST = 1;
    /**
     * It is the one with the greatest value in the column at {@link #SPEC_TIME_OFFSET}, the last one of those with the same.
     */
    public static final int NEWNESS_TIME = 0;
    /**
     * The order in which the keys first came in the input.
     */
    public static final int ORDER_KEYS = 1;
    /**
     * That of the listed symbols, see {@link #KEYS_LISTED_OFFSET}.
     */
    public static final int ORDER_LISTED = 2;
    /**
     * The order of the rows in the input, from the oldest on.
     */
    public static final int ORDER_ROWS = 0;
    /**
     * The bits of the ids that change places for these to tell the order of the rows, see {@link #SPEC_IS_ID_ORDER_OFFSET}.
     */
    public static final int SPEC_FLIP_OFFSET = 56;
    /**
     * Whether the output has the id of each row behind its columns, a LONG, which takes {@link #SPEC_IS_ID_ORDER_OFFSET}.
     */
    public static final int SPEC_HAS_IDS_OFFSET = 52;
    /**
     * Whether the ids of the rows tell their order, from the oldest on, rather than their places in the input.
     */
    public static final int SPEC_IS_ID_ORDER_OFFSET = 48;
    public static final int SPEC_KEPT_COUNT_OFFSET = 24;
    /**
     * The address of the columns of the output.
     */
    public static final int SPEC_KEPT_OFFSET = 16;
    public static final int SPEC_KEYS_OFFSET = 0;
    public static final int SPEC_KEY_COUNT_OFFSET = 8;
    public static final int SPEC_NEWNESS_OFFSET = 40;
    public static final int SPEC_ORDER_OFFSET = 44;
    public static final int SPEC_SIZE = 64;
    /**
     * The column of the timestamp, for {@link #NEWNESS_TIME}.
     */
    public static final int SPEC_TIME_OFFSET = 32;
    private static final MethodHandle BEGIN_PART = NativeCalls.bind("qdb_latest_reader_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle COUNT_PARTS = NativeCalls.bind("qdb_latest_parts", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_latest_create", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_DRIVER = NativeCalls.bind("qdb_latest_create_driver", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_READER = NativeCalls.bind("qdb_latest_create_reader", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPEC = NativeCalls.bind("qdb_latest_create_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_latest_destroy", null, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY_DRIVER = NativeCalls.bind("qdb_latest_destroy_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_READER = NativeCalls.bind("qdb_latest_destroy_reader", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPEC = NativeCalls.bind("qdb_latest_destroy_spec", null, JAVA_LONG);
    private static final MethodHandle END = NativeCalls.bindGetter("qdb_latest_end", JAVA_LONG);
    private static final MethodHandle FAILURE = NativeCalls.bindGetter("qdb_latest_failure", JAVA_LONG);
    private static final MethodHandle FINISH = NativeCalls.bind("qdb_latest_finish", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle MERGE = NativeCalls.bind("qdb_latest_merge", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_ROUND = NativeCalls.bind("qdb_latest_next_round", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_latest_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RECYCLE = NativeCalls.bind("qdb_latest_recycle", null, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_latest_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_DRIVER = NativeCalls.bind("qdb_latest_renew_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_READER = NativeCalls.bind("qdb_latest_renew_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle REOPEN = NativeCalls.bind("qdb_latest_reopen", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle READ_INDEX = NativeCalls.bind("qdb_latest_read_index", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READ = NativeCalls.bind("qdb_latest_reader_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeLatestOn() {
    }

    /**
     * Has {@code reader} go to part {@code part} of the output.
     */
    public static void beginPart(long reader, long latest, long part) {
        try {
            NativeCalls.check((long) BEGIN_PART.invokeExact(reader, latest, part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Counts the parts of the output, once no round is left.
     */
    public static long countParts(long latest) {
        try {
            return NativeCalls.check((long) COUNT_PARTS.invokeExact(latest));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A LATEST ON over rows of any keys, or, where {@code keys} describes them, see {@link #KEYS_SIZE}, over an input that
     * comes newest first and whose keys are symbols of a table: it finds their rows without a hash, and ends the input
     * once every key has its row. {@code driverCount}: the most drivers that the execution has.
     */
    public static long create(long spec, long allocator, long keys, int driverCount) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(spec, allocator, keys, driverCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createDriver(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_DRIVER.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createReader(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_READER.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@code spec}: the columns and the order, see {@link #SPEC_SIZE}.
     */
    public static long createSpec(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPEC.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@code driver}: one that stays for the next execution, see {@link #renewDriver}, and gets the memory of its rows back,
     * or 0.
     */
    public static void destroy(long latest, long driver) {
        try {
            DESTROY.invokeExact(latest, driver);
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

    public static void destroyReader(long reader) {
        try {
            DESTROY_READER.invokeExact(reader);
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
     * The ordinal of the first morsel that can end, wherever its driver is, and with it all later ones, as no other row of
     * them is the latest one of a key, after a {@link #push} that returned {@link NativeRowBatch#PROGRESS_DONE_EARLY}.
     */
    public static int end(long driver) {
        try {
            return (int) Math.min(NativeCalls.check((long) END.invokeExact(driver)), Integer.MAX_VALUE);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error, see {@link NativeExpressions#cellError}, after a {@link #push} that failed.
     */
    public static long failure(long driver) {
        try {
            return NativeCalls.check((long) FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input of a driver.
     */
    public static void finish(long driver) {
        try {
            NativeCalls.check((long) FINISH.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Runs task {@code task} of the round with the memory of {@code driver}.
     */
    public static void merge(long latest, long driver, long task) {
        try {
            NativeCalls.check((long) MERGE.invokeExact(latest, driver, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Plans the next round of the merge, once every driver finished and the tasks of the last round ended, and returns the
     * number of its tasks, or 0 when the output is ready.
     */
    public static long nextRound(long latest) {
        try {
            return NativeCalls.check((long) NEXT_ROUND.invokeExact(latest));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes the rows that {@code input} describes, see {@link #INPUT_SIZE}, and returns
     * {@link NativeRowBatch#PROGRESS_NEEDS_INPUT}, {@link NativeRowBatch#PROGRESS_DONE_EARLY} or
     * {@link NativeRowBatch#PROGRESS_FAILED}, see {@link #failure}.
     */
    public static int push(long latest, long driver, long input) {
        try {
            return (int) NativeCalls.check((long) PUSH.invokeExact(latest, driver, input));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows of the part, at most {@code maxRows}, to {@code batch}, a {@link NativeRowBatch}, and returns
     * {@link NativeRowBatch#PROGRESS_HAS_OUTPUT} or, with the last ones, {@link NativeRowBatch#PROGRESS_NEEDS_INPUT}.
     */
    public static int read(long reader, long latest, long maxRows, long batch) {
        try {
            return (int) NativeCalls.check((long) READ.invokeExact(reader, latest, maxRows, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Finds the newest row in a frame of each key that no newer frame has a row of, by the bitmap index of the partition,
     * see {@link #INDEX_SIZE}. The rows come in the order of the keys, as rows of the frame.
     */
    public static void readIndex(long desc) {
        try {
            NativeCalls.check((long) READ_INDEX.invokeExact(desc));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Gives {@code driver}'s rows back and clears {@code latest} at execution release, keeping it for the next execution.
     */
    public static void recycle(long latest, long driver) {
        try {
            RECYCLE.invokeExact(latest, driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Frees {@code excess} bytes of a kept LATEST ON execution, or all that it can.
     */
    public static void renew(long latest, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(latest, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Reopens a kept LATEST ON execution for another run, reusing its buffers.
     */
    public static void reopen(long latest, long spec, long keys, int driverCount) {
        try {
            NativeCalls.check((long) REOPEN.invokeExact(latest, spec, keys, driverCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a driver as it was when it was new, for the next execution, and frees {@code excess} bytes of its memory, or all
     * that it can.
     */
    public static void renewDriver(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_DRIVER.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * As {@link #renewDriver}, for a reader.
     */
    public static void renewReader(long reader, long excess) {
        try {
            NativeCalls.check((long) RENEW_READER.invokeExact(reader, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
