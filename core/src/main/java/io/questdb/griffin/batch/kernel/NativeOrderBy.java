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
 * ORDER BY of the Rust engine, with or without a LIMIT, see {@code qdbr/src/kernel/order_by/mod.rs}: it encodes the keys
 * of the rows of many drivers, keeps the rows, or refers to them by locators, and returns them in their order.
 * <p>
 * An execution makes one with {@link #create}, or goes on with that of the last one with {@link #renew}. Then come, in
 * this order:
 * <ol>
 *     <li>{@link #push} of the batches of each driver, and {@link #finish}; the calls of different drivers may
 *     overlap.</li>
 *     <li>{@link #nextRound}, alone, and {@link #merge} of each part it counts, which any drivers run at once, until no
 *     part is left.</li>
 *     <li>{@link #read}, by any threads at once. For an operator that copies no column it returns the locators of the rows
 *     alone, by which a {@link NativeRowFetch} finds them.</li>
 * </ol>
 * An address a call takes is read during the call alone, but for the dictionaries of a round. A failed call throws a
 * {@code CairoException}, flagged out of memory when the allocator refused.
 */
public final class NativeOrderBy {
    // the description: longs, the address of the columns (see NativeColumns#COLUMN_SIZE) and their count
    public static final int DESC_COLUMNS_OFFSET = 24;
    public static final int DESC_COLUMN_COUNT_OFFSET = 32;
    // the address of a long for each key: the address of its dictionary, see NativeDictionary, or 0 for one that is not
    // known yet and for a key of another type
    public static final int DESC_DICTIONARIES_OFFSET = 8;
    public static final int DESC_DRIVERS_OFFSET = 80;
    // the rows of the input at most, 0 when nothing tells
    public static final int DESC_EXPECTED_ROWS_OFFSET = 88;
    // the flags below
    public static final int DESC_FLAGS_OFFSET = 40;
    // the address of the keys, as NativeSort describes them, and their count
    public static final int DESC_KEYS_OFFSET = 0;
    public static final int DESC_KEY_COUNT_OFFSET = 16;
    // the rows that the LIMIT keeps, negative for every row, and how many of the first and the last of them to skip
    public static final int DESC_LIMIT_OFFSET = 56;
    // what the locator of a row is above its id
    public static final int DESC_LOCATOR_OFFSET_OFFSET = 48;
    public static final int DESC_SIZE = 112;
    public static final int DESC_SKIP_FIRST_OFFSET = 64;
    public static final int DESC_SKIP_LAST_OFFSET = 72;
    // the address of a SORTED_ORDER_SIZE entry per key (cached sorted symbol keys), or 0 when absent
    public static final int DESC_SORTED_ORDERS_OFFSET = 104;
    // the bits, of an id or of a place in the input, that order rows of equal keys the other way round
    public static final int DESC_TIE_MASK_OFFSET = 96;
    // per-key cached sorted symbol order: address of an int array of count keys in ascending text order
    public static final int SORTED_ORDER_COUNT_OFFSET = 8;
    public static final int SORTED_ORDER_KEYS_OFFSET = 0;
    public static final int SORTED_ORDER_SIZE = 16;
    // rows of equal keys go by their ids, rather than in the order of the input
    public static final int FLAG_HAS_IDS = 4;
    // the rows have locators: with columns, the last column that a read returns, otherwise all that it returns
    public static final int FLAG_HAS_LOCATOR = 8;
    // the input comes in the order of the first key, so a LIMIT of the first rows ends it early
    public static final int FLAG_IS_PRESORTED = 2;
    // the rows come in the reverse of the order, from one driver and under no LIMIT
    public static final int FLAG_IS_REVERSED = 16;
    // the LIMIT keeps the last rows rather than the first
    public static final int FLAG_KEEPS_LAST = 1;
    /**
     * Return code of {@link #barPrefilterScan} when the atomic Top-K bar is not active yet.
     */
    public static final int BAR_PREFILTER_INACTIVE = -3;
    private static final MethodHandle ACTIVE_BAR = NativeCalls.bindGetter("qdb_order_by_active_bar", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BAR_BOUND = NativeCalls.bindGetter("qdb_order_by_bar_bound", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BAR_PREFILTER_SCAN = NativeCalls.bind(
            "qdb_order_by_bar_prefilter_scan",
            JAVA_LONG,
            JAVA_LONG,
            JAVA_LONG,
            JAVA_LONG,
            JAVA_INT,
            JAVA_LONG,
            JAVA_INT,
            JAVA_LONG,
            JAVA_LONG
    );
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_order_by_create", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_order_by_destroy", null, JAVA_LONG);
    private static final MethodHandle FAILURE = NativeCalls.bindGetter("qdb_order_by_failure", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH = NativeCalls.bind("qdb_order_by_finish", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle HELD_ROWS = NativeCalls.bindGetter("qdb_order_by_held_rows", JAVA_LONG);
    private static final MethodHandle MERGE = NativeCalls.bind("qdb_order_by_merge", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEEDS = NativeCalls.bind("qdb_order_by_needs", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_ROUND = NativeCalls.bind("qdb_order_by_next_round", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_order_by_push", JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READ = NativeCalls.bind("qdb_order_by_read", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READ_LOCATORS = NativeCalls.bind("qdb_order_by_read_locators", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_order_by_renew", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle ROWS = NativeCalls.bindGetter("qdb_order_by_rows", JAVA_LONG);
    private static final MethodHandle SIZE_OF_DESC = NativeCalls.bindGetter("qdb_order_by_desc_size");
    private static final MethodHandle TEXT_BYTES = NativeCalls.bindGetter("qdb_order_by_text_bytes", JAVA_LONG);
    private static final MethodHandle TRIM_IDLE = NativeCalls.bind("qdb_order_by_trim_idle", JAVA_LONG, JAVA_LONG);

    private NativeOrderBy() {
    }

    /**
     * Reads the current atomic primary-key Top-K bar word into {@code outWord} (1 long) when the bar can eliminate
     * rows on the first sort key, returning {@code true}; returns {@code false} otherwise.
     */
    public static boolean activeBar(long orderBy, long outWord) {
        try {
            return (long) ACTIVE_BAR.invokeExact(orderBy, outWord) == 1;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Reads the current atomic Top-K bar on the first sort key into {@code outBound} as two longs
     * ({@code [opFlags, boundBits]}) for Parquet row-group pruning, or returns {@code false} when no driver has
     * tightened the bar yet or the first key cannot be pruned via min/max statistics.
     */
    public static boolean barBound(long orderBy, long outBound) {
        try {
            return (long) BAR_BOUND.invokeExact(orderBy, outBound) == 1;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Scans {@code rows} contiguous fixed-width values of the primary ORDER BY key at {@code dataAddr} (or canonical
     * NULL for every row when {@code isAbsent} is true) against the current atomic Top-K bar, writing strictly
     * ascending surviving row offsets {@code [0, rows)} into {@code outRowsAddr}.
     *
     * @return count {@code >= 0} of surviving offsets, {@code ScanPrefilter.MATCH_ALL} (-2),
     * {@code ScanPrefilter.UNSUPPORTED} (-1), or {@link #BAR_PREFILTER_INACTIVE} (-3)
     */
    public static int barPrefilterScan(
            long orderBy,
            long dataAddr,
            long dataSize,
            int colType,
            int rows,
            boolean isAbsent,
            long outRowsAddr,
            long outCap
    ) {
        try {
            return (int) NativeCalls.check((long) BAR_PREFILTER_SCAN.invokeExact(
                    orderBy,
                    dataAddr,
                    dataSize,
                    colType,
                    (long) rows,
                    isAbsent ? 1 : 0,
                    outRowsAddr,
                    outCap
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes the operator that the {@link #DESC_SIZE} bytes at {@code desc} describe, which allocates through the
     * {@code QdbAllocator} at {@code allocator}.
     */
    public static long create(long allocator, long desc) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(allocator, desc));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The size of a description as Rust lays it out, which {@link #DESC_SIZE} must equal.
     */
    public static long descSize() {
        try {
            return NativeCalls.check((long) SIZE_OF_DESC.invokeExact());
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long orderBy) {
        try {
            DESTROY.invokeExact(orderBy);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error of the key that failed in the last {@link #push} of the driver, see
     * {@link NativeExpressions#cellError}.
     */
    public static long failure(long orderBy, int driver) {
        try {
            return NativeCalls.check((long) FAILURE.invokeExact(orderBy, (long) driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input of the driver.
     */
    public static void finish(long orderBy, int driver) {
        try {
            NativeCalls.check((long) FINISH.invokeExact(orderBy, (long) driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The rows that the drivers kept until the input ended, once the order is complete.
     */
    public static long heldRows(long orderBy) {
        try {
            return NativeCalls.check((long) HELD_ROWS.invokeExact(orderBy));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Completes a part of the round. No more parts complete at once than the operator has drivers.
     */
    public static void merge(long orderBy, int part) {
        try {
            NativeCalls.check((long) MERGE.invokeExact(orderBy, (long) part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether the order may need a row of the morsel {@code morsel}, or of a later one, that no driver pushed, once every
     * driver finished and before the first round.
     */
    public static boolean needs(long orderBy, long morsel) {
        try {
            return NativeCalls.check((long) NEEDS.invokeExact(orderBy, morsel)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Cuts the next round into parts and returns their number, 0 when the order is complete. {@code dictionaries} is the
     * address of a long for each of the {@code count} keys: the address of its dictionary, which lasts for the round, or
     * 0 for a key of another type and for one that is NULL in every row.
     */
    public static int nextRound(long orderBy, long dictionaries, int count) {
        try {
            return (int) NativeCalls.check((long) NEXT_ROUND.invokeExact(orderBy, dictionaries, (long) count));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes a batch of morsel {@code morsel} from the driver, whose morsels follow the order of the input: the
     * {@code columnCount} columns that {@code columns} describes, and their ids, the LONG column that {@code ids}
     * describes, or 0, each {@code idBase} higher where the column has no data. Returns
     * {@link NativeRowBatch#PROGRESS_NEEDS_INPUT}, {@link NativeRowBatch#PROGRESS_DONE_EARLY} when the LIMIT keeps no row
     * that follows, or {@link NativeRowBatch#PROGRESS_FAILED} when a key failed, see {@link #failure}.
     */
    public static int push(long orderBy, int driver, long morsel, long columns, int columnCount, int rowCount, long ids, long idBase) {
        try {
            return (int) NativeCalls.check((long) PUSH.invokeExact(orderBy, (long) driver, morsel, columns, (long) columnCount, (long) rowCount, ids, idBase));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes {@code rowCount} rows from row {@code from} of the order on to {@code batch}, see {@link NativeRowBatch}: the
     * columns of the description, then the locators of the rows if they have any.
     */
    public static void read(long orderBy, long from, int rowCount, long batch) {
        try {
            NativeCalls.check((long) READ.invokeExact(orderBy, from, (long) rowCount, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the locators of {@code count} rows, from row {@code from} of the order on, to the longs at {@code to}.
     */
    public static void readLocators(long orderBy, long from, int count, long to) {
        try {
            NativeCalls.check((long) READ_LOCATORS.invokeExact(orderBy, from, (long) count, to));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the last execution of the operator, unless a call of it failed, and begins the one that {@code desc} describes as
     * for {@link #create}, by the same keys.
     */
    public static void renew(long orderBy, long desc) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(orderBy, desc));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The rows of the complete order.
     */
    public static long rowCount(long orderBy) {
        try {
            return NativeCalls.check((long) ROWS.invokeExact(orderBy));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes that the operator copied of the values of varying size, each with its entry of 16 bytes, once the order
     * is complete.
     */
    public static long textBytes(long orderBy) {
        try {
            return NativeCalls.check((long) TEXT_BYTES.invokeExact(orderBy));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Drops driver slots that did not push any rows in the finished execution so stale drivers from prior
     * executions do not inflate idle memory while active drivers and sort state stay intact.
     */
    public static void trimIdle(long orderBy) {
        try {
            NativeCalls.check((long) TRIM_IDLE.invokeExact(orderBy));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
