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
 * The joins by time of the batch engine that read both sides in time order and keep the rows until their times have passed:
 * ASOF and LT JOIN on one thread, SPLICE JOIN and MARKOUT JOIN. See {@link NativeTimeJoins} for the objects, the batches,
 * the output and the descriptions they share. The output of a SPLICE and a MARKOUT join has the columns of the left side
 * and then those of the right one.
 * <p>
 * An ASOF join on one thread returns {@link NativeRowBatch#PROGRESS_NEEDS_INPUT} until it has the right rows a left batch
 * needs, and keeps the latest row of each key alone.
 * <p>
 * One thread feeds a MARKOUT join and begins its stages; the tasks of a stage go to any number of drivers at once. The next
 * call that feeds the join waits for all of them.
 * <p>
 * Drivers share a SPLICE join by ranges of time, in rounds. {@link #nextSpliceRound} plans a round once every task of the one
 * before ended, and each task goes to one driver, see {@link #beginSplice}. The driver then calls {@link #beginSpliceStage}
 * and reads the batches of the stage, until it has none: the task waits for rows of {@link #spliceSide}, or is over. The
 * tasks with the lower numbers have the earlier rows of the output. A join of one range has a single task, and takes sides
 * of any origin. The sides of any other are tables, which each driver reads itself, see {@link #beginSpliceRows}.
 */
public final class NativeSweepJoins {
    // side source kinds in RangesDesc
    public static final int SIDE_STORE = 2;
    public static final int SIDE_STREAM = 0;
    public static final int SIDE_TABLE = 1;
    // how drivers share a SPLICE join: the right table (when both sides are tables), finalized left/right SpliceStores,
    // side kinds, frame timestamp column of each table side, number of ranges, width, and ordering
    public static final int RANGES_COUNT_OFFSET = 40;
    public static final int RANGES_IS_ORDERED_OFFSET = 56;
    public static final int RANGES_LEFT_KIND_OFFSET = 24;
    public static final int RANGES_LEFT_STORE_OFFSET = 8;
    public static final int RANGES_LEFT_TIME_OFFSET = 32;
    public static final int RANGES_RIGHT_KIND_OFFSET = 28;
    public static final int RANGES_RIGHT_STORE_OFFSET = 16;
    public static final int RANGES_RIGHT_TIME_OFFSET = 36;
    public static final int RANGES_SIZE = 64;
    public static final int RANGES_TABLE_OFFSET = 0;
    public static final int RANGES_WIDTH_OFFSET = 48;
    // a materialized side of a SPLICE join (StoreDesc): columns to retain, count, time column, and upstream batch column count
    public static final int STORE_BATCH_COLUMNS_OFFSET = 24;
    public static final int STORE_COLUMNS_OFFSET = 0;
    public static final int STORE_COLUMN_COUNT_OFFSET = 8;
    public static final int STORE_SIZE = 32;
    public static final int STORE_TIME_OFFSET = 16;
    // both sides of a join: the keys, the types of the columns of each side, and their times; the right side of a
    // MARKOUT join has its offsets in the place of the times
    public static final int SWEEP_KEYS_OFFSET = 0;
    public static final int SWEEP_KEY_COUNT_OFFSET = 8;
    public static final int SWEEP_LEFT_COUNT_OFFSET = 24;
    public static final int SWEEP_LEFT_OFFSET = 16;
    public static final int SWEEP_LEFT_TIME_OFFSET = 48;
    public static final int SWEEP_RIGHT_COUNT_OFFSET = 40;
    public static final int SWEEP_RIGHT_OFFSET = 32;
    public static final int SWEEP_RIGHT_TIME_OFFSET = 56;
    public static final int SWEEP_SIZE = 64;
    private static final MethodHandle BEGIN_ASOF = NativeCalls.bind("qdb_time_begin_streamed", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle BEGIN_MARKOUT = NativeCalls.bind("qdb_time_begin_markout", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle BEGIN_MARKOUT_STAGE = NativeCalls.bind("qdb_time_begin_markout_stage", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BEGIN_SPLICE = NativeCalls.bind("qdb_time_begin_splice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle BEGIN_SPLICE_ROWS = NativeCalls.bind("qdb_time_begin_splice_rows", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle BEGIN_SPLICE_STAGE = NativeCalls.bind("qdb_time_begin_splice_stage", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CLEAR_SPLICE = NativeCalls.bind("qdb_time_clear_splice", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_ASOF = NativeCalls.bind("qdb_time_create_streamed", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_MARKOUT = NativeCalls.bind("qdb_time_create_markout", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_MARKOUT_DRIVER = NativeCalls.bind("qdb_time_create_markout_driver", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPLICE = NativeCalls.bind("qdb_time_create_splice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPLICE_DRIVER = NativeCalls.bind("qdb_time_create_splice_driver", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPLICE_STORE = NativeCalls.bind("qdb_time_create_splice_store", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPLICE_STORE_DRIVER = NativeCalls.bind("qdb_time_create_splice_store_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CUT_ASOF = NativeCalls.bind("qdb_time_cut_streamed", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY_ASOF = NativeCalls.bind("qdb_time_destroy_streamed", null, JAVA_LONG);
    private static final MethodHandle DESTROY_MARKOUT = NativeCalls.bind("qdb_time_destroy_markout", null, JAVA_LONG);
    private static final MethodHandle DESTROY_MARKOUT_DRIVER = NativeCalls.bind("qdb_time_destroy_markout_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPLICE = NativeCalls.bind("qdb_time_destroy_splice", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPLICE_DRIVER = NativeCalls.bind("qdb_time_destroy_splice_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPLICE_STORE = NativeCalls.bind("qdb_time_destroy_splice_store", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPLICE_STORE_DRIVER = NativeCalls.bind("qdb_time_destroy_splice_store_driver", null, JAVA_LONG);
    private static final MethodHandle FINALIZE_SPLICE_STORE = NativeCalls.bind("qdb_time_finalize_splice_store", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle FINISH_ASOF = NativeCalls.bind("qdb_time_finish_streamed", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH_MARKOUT = NativeCalls.bind("qdb_time_finish_markout", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH_SPLICE = NativeCalls.bind("qdb_time_finish_splice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle FINISH_SPLICE_STORE = NativeCalls.bind("qdb_time_finish_splice_store", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle HAS_NULL_TIME = NativeCalls.bindGetter("qdb_time_streamed_has_null_time", JAVA_LONG);
    private static final MethodHandle MARKOUT_FAILURE = NativeCalls.bind("qdb_time_markout_failure", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle MATCHED_ASOF = NativeCalls.bind("qdb_time_streamed_matched", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_ASOF = NativeCalls.bind("qdb_time_next_streamed", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_MARKOUT = NativeCalls.bind("qdb_time_next_markout", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_SPLICE_ROUND = NativeCalls.bind("qdb_time_next_splice_round", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH_ASOF = NativeCalls.bind("qdb_time_push_streamed", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle PUSH_MARKOUT = NativeCalls.bind("qdb_time_push_markout", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle PUSH_MARKOUT_OFFSETS = NativeCalls.bind("qdb_time_push_markout_offsets", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle PUSH_SPLICE = NativeCalls.bind("qdb_time_push_splice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle PUSH_SPLICE_FROM_STORE = NativeCalls.bind("qdb_time_push_splice_from_store", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle PUSH_SPLICE_STORE = NativeCalls.bind("qdb_time_push_splice_store", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle READ_SPLICE = NativeCalls.bind("qdb_time_read_splice", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle RENEW_MARKOUT = NativeCalls.bind("qdb_time_renew_markout", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_MARKOUT_DRIVER = NativeCalls.bind("qdb_time_renew_markout_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_SPLICE = NativeCalls.bind("qdb_time_renew_splice", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_SPLICE_DRIVER = NativeCalls.bind("qdb_time_renew_splice_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_SPLICE_STORE = NativeCalls.bind("qdb_time_renew_splice_store", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_SPLICE_STORE_DRIVER = NativeCalls.bind("qdb_time_renew_splice_store_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RESET_SPLICE = NativeCalls.bind("qdb_time_reset_splice", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SPLICE_FAILED_SIDE = NativeCalls.bind("qdb_time_splice_failed_side", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SPLICE_FAILURE = NativeCalls.bind("qdb_time_splice_failure", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SPLICE_RANGES = NativeCalls.bind("qdb_time_splice_ranges", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SPLICE_SIDE = NativeCalls.bind("qdb_time_splice_side", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SPLICE_SLICES = NativeCalls.bind("qdb_time_splice_slices", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle SPLICE_STORE_ROWS = NativeCalls.bind("qdb_time_splice_store_rows", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SPLICE_STORE_TIME_AT = NativeCalls.bind("qdb_time_splice_store_time_at", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

    private NativeSweepJoins() {
    }

    /**
     * Takes a left batch.
     */
    public static void beginAsof(long join, long columns, int columnCount, int rows) {
        try {
            NativeCalls.check((long) BEGIN_ASOF.invokeExact(join, columns, columnCount, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins a task of the stage.
     */
    public static void beginMarkout(long driver, long join, int task) {
        try {
            NativeCalls.check((long) BEGIN_MARKOUT.invokeExact(driver, join, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins the next stage, once every task of the one before is done, and returns its number of tasks. Before the
     * left side ended a stage has at least {@code wanted} rows, so 1 takes what is there. Without a task the join needs
     * left rows, or is over after its last one, see {@link #markoutFailure}.
     */
    public static int beginMarkoutStage(long join, long wanted) {
        try {
            return (int) NativeCalls.check((long) BEGIN_MARKOUT_STAGE.invokeExact(join, wanted));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins a task of the round, and returns the number of the range whose rows it takes, or -1 when it takes none.
     */
    public static int beginSplice(long driver, long join, int task) {
        try {
            return (int) NativeCalls.check((long) BEGIN_SPLICE.invokeExact(driver, join, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins to read the rows of the range from both sides (tables or stores): those whose times lie behind a first time
     * and not behind a last one, in the unit of the side. {@code hasNulls} is true for range 0 so NULL timestamps
     * belong exclusively there.
     */
    public static void beginSpliceRows(long driver, long join, long leftFrom, long leftTo, long rightFrom, long rightTo, boolean hasNulls) {
        try {
            NativeCalls.check((long) BEGIN_SPLICE_ROWS.invokeExact(driver, join, leftFrom, leftTo, rightFrom, rightTo, hasNulls ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Begins the next stage of the task, once every batch of the one before was read, and returns its number of batches. While the
     * task waits for a side, a stage has at least {@code wanted} rows, so 1 takes what is there. Without a batch the task waits
     * for {@link #spliceSide}, or is over when that is none, see {@link #spliceFailure}.
     */
    public static int beginSpliceStage(long driver, long join, long wanted) {
        try {
            return (int) NativeCalls.check((long) BEGIN_SPLICE_STAGE.invokeExact(driver, join, wanted));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * An ASOF or LT join on one thread, of the {@link #SWEEP_SIZE} bytes at {@code sweep}, whose left side needs no
     * columns, and the {@link NativeTimeJoins#ASOF_SIZE} bytes at {@code asof}.
     */
    public static long createAsof(long sweep, long allocator, long asof) {
        try {
            return NativeCalls.check((long) CREATE_ASOF.invokeExact(sweep, allocator, asof));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A MARKOUT join, without keys.
     */
    public static long createMarkout(long sweep, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_MARKOUT.invokeExact(sweep, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createMarkoutDriver(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_MARKOUT_DRIVER.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A SPLICE join, which drivers share as the {@link #RANGES_SIZE} bytes at {@code ranges} say, or of one range when that is 0.
     */
    public static long createSplice(long sweep, long allocator, long ranges) {
        try {
            return NativeCalls.check((long) CREATE_SPLICE.invokeExact(sweep, allocator, ranges));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createSpliceDriver(long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPLICE_DRIVER.invokeExact(allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createSpliceStore(long desc, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPLICE_STORE.invokeExact(desc, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createSpliceStoreDriver(long store, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPLICE_STORE_DRIVER.invokeExact(store, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the left batch with its {@link #matchedAsof} rows, for a caller that has no right batch now. The next left
     * batch begins behind them.
     */
    public static void cutAsof(long join, long batch) {
        try {
            NativeCalls.check((long) CUT_ASOF.invokeExact(join, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Clears table references and round state of {@code join} before releasing its tables.
     */
    public static void clearSplice(long join) {
        try {
            NativeCalls.check((long) CLEAR_SPLICE.invokeExact(join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyAsof(long join) {
        try {
            DESTROY_ASOF.invokeExact(join);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyMarkout(long join) {
        try {
            DESTROY_MARKOUT.invokeExact(join);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyMarkoutDriver(long driver) {
        try {
            DESTROY_MARKOUT_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Resets a SPLICE join for another execution, freeing {@code excess} bytes or all it can.
     */
    public static void renewSplice(long join, long excess) {
        try {
            NativeCalls.check((long) RENEW_SPLICE.invokeExact(join, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Reconfigures {@code join} for a new execution's {@code ranges} (or 0 for a single non-table range).
     */
    public static void resetSplice(long join, long ranges) {
        try {
            NativeCalls.check((long) RESET_SPLICE.invokeExact(join, ranges));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroySplice(long join) {
        try {
            DESTROY_SPLICE.invokeExact(join);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroySpliceDriver(long driver) {
        try {
            DESTROY_SPLICE_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroySpliceStore(long store) {
        try {
            DESTROY_SPLICE_STORE.invokeExact(store);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroySpliceStoreDriver(long driver) {
        try {
            DESTROY_SPLICE_STORE_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void finalizeSpliceStore(long store, long dictionaries, int dictionaryCount, long failedMorsel) {
        try {
            NativeCalls.check((long) FINALIZE_SPLICE_STORE.invokeExact(store, dictionaries, dictionaryCount, failedMorsel));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Tells that the right side has no more rows.
     */
    public static void finishAsof(long join) {
        try {
            NativeCalls.check((long) FINISH_ASOF.invokeExact(join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Tells that the left side has no more rows.
     */
    public static void finishMarkout(long join) {
        try {
            NativeCalls.check((long) FINISH_MARKOUT.invokeExact(join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Tells that the range has no more rows of a side: it has none, or, with {@code isFailed}, the next one failed. The join is
     * over there then, and {@link #spliceFailure} is a {@link NativeExpressions#isServerError server error}.
     */
    public static void finishSplice(long driver, long join, boolean isRight, boolean isFailed) {
        try {
            NativeCalls.check((long) FINISH_SPLICE.invokeExact(driver, join, isRight ? 1 : 0, isFailed ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void finishSpliceStore(long driver, long store) {
        try {
            NativeCalls.check((long) FINISH_SPLICE_STORE.invokeExact(driver, store));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether a right row that an ASOF join took has no time.
     */
    public static boolean hasNullTime(long join) {
        try {
            return NativeCalls.check((long) HAS_NULL_TIME.invokeExact(join)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error, see {@link NativeExpressions#cellError}, of the left row at which the join is over, or
     * 0.
     */
    public static long markoutFailure(long join) {
        try {
            return NativeCalls.check((long) MARKOUT_FAILURE.invokeExact(join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * How many rows of the left batch have their match, or need no further right row to have none.
     */
    public static int matchedAsof(long join) {
        try {
            return (int) NativeCalls.check((long) MATCHED_ASOF.invokeExact(join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Goes on with the left batch: {@link NativeRowBatch#PROGRESS_NEEDS_INPUT} asks for a right batch, or the end of
     * the right side, or for {@link #cutAsof}. {@link NativeRowBatch#PROGRESS_HAS_OUTPUT} ends the left batch, with an
     * output as that of {@link NativeTimeJoins#joinAsof}.
     */
    public static int nextAsof(long join, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT_ASOF.invokeExact(join, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The next rows of the task, or {@link NativeRowBatch#PROGRESS_NEEDS_INPUT} at its end.
     */
    public static int nextMarkout(long driver, long join, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT_MARKOUT.invokeExact(driver, join, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Plans the next round, once every task of the one before ended, and returns its number of tasks, or 0 when the join is over.
     */
    public static int nextSpliceRound(long join) {
        try {
            return (int) NativeCalls.check((long) NEXT_SPLICE_ROUND.invokeExact(join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes a right batch.
     */
    public static void pushAsof(long join, long columns, int columnCount, long lasting, int rows) {
        try {
            NativeCalls.check((long) PUSH_ASOF.invokeExact(join, columns, columnCount, lasting, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes a left batch, and returns whether the join takes more.
     */
    public static boolean pushMarkout(long join, long columns, int columnCount, long lasting, int rows) {
        try {
            return NativeCalls.check((long) PUSH_MARKOUT.invokeExact(join, columns, columnCount, lasting, rows)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes a batch of the right side, all of which come before the first left one, and returns whether the join ended
     * due to an offset cell error.
     */
    public static boolean pushMarkoutOffsets(long join, long columns, int columnCount, long lasting, int rows) {
        try {
            return NativeCalls.check((long) PUSH_MARKOUT_OFFSETS.invokeExact(join, columns, columnCount, lasting, rows)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes a batch of a side of the range.
     */
    public static void pushSplice(long driver, long join, boolean isRight, long columns, int columnCount, long lasting, int rows) {
        try {
            NativeCalls.check((long) PUSH_SPLICE.invokeExact(driver, join, isRight ? 1 : 0, columns, columnCount, lasting, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Pulls the next batch from a materialized {@code SpliceStore} side into the active sweep, returning true when a
     * batch was pushed or false after finishing the exhausted side.
     */
    public static boolean pushSpliceFromStore(long driver, long join, boolean isRight) {
        try {
            return NativeCalls.check((long) PUSH_SPLICE_FROM_STORE.invokeExact(driver, join, isRight ? 1 : 0)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void pushSpliceStore(long driver, long store, long morselOrdinal, long columns, int columnCount, int rows) {
        try {
            NativeCalls.check((long) PUSH_SPLICE_STORE.invokeExact(driver, store, morselOrdinal, columns, columnCount, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Reads the batch {@code at} of the stage.
     */
    public static void readSplice(long driver, long join, int at, long batch) {
        try {
            NativeCalls.check((long) READ_SPLICE.invokeExact(driver, join, at, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Resets a MARKOUT join for another execution, freeing {@code excess} bytes or all it can.
     */
    public static void renewMarkout(long join, long excess) {
        try {
            NativeCalls.check((long) RENEW_MARKOUT.invokeExact(join, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Resets a MARKOUT driver for another execution, freeing {@code excess} bytes or all it can.
     */
    public static void renewMarkoutDriver(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_MARKOUT_DRIVER.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a driver as it was when it was new, for the join of the next execution. It frees {@code excess} bytes of its memory,
     * or all that it can.
     */
    public static void renewSpliceDriver(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_SPLICE_DRIVER.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewSpliceStore(long store, long excess) {
        try {
            NativeCalls.check((long) RENEW_SPLICE_STORE.invokeExact(store, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewSpliceStoreDriver(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_SPLICE_STORE_DRIVER.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The side whose error ended the join: 0 for left, 1 for right, or -1 for none.
     */
    public static int spliceFailedSide(long driver) {
        try {
            return (int) NativeCalls.check((long) SPLICE_FAILED_SIDE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error, see {@link NativeExpressions#cellError}, at which the join is over, or 0, once the task is
     * over.
     */
    public static long spliceFailure(long driver) {
        try {
            return NativeCalls.check((long) SPLICE_FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * How many of the ranges, from the first one on, tasks took so far, those of the round included.
     */
    public static int spliceRanges(long join) {
        try {
            return (int) NativeCalls.check((long) SPLICE_RANGES.invokeExact(join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The side that the task waits for, 0 for the left one and 1 for the right one, or -1.
     */
    public static int spliceSide(long driver) {
        try {
            return (int) NativeCalls.check((long) SPLICE_SIDE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The slices by which a driver reads the table of a side, see {@link NativeSlices}, which stay where they are as long as
     * the driver does.
     */
    public static long spliceSlices(long driver, long join, boolean isRight) {
        try {
            return NativeCalls.check((long) SPLICE_SLICES.invokeExact(driver, join, isRight ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long spliceStoreRows(long store) {
        try {
            return NativeCalls.check((long) SPLICE_STORE_ROWS.invokeExact(store));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void spliceStoreTimeAt(long store, long row, long outTimeAddress) {
        try {
            NativeCalls.check((long) SPLICE_STORE_TIME_AT.invokeExact(store, row, outTimeAddress));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
