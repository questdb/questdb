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

import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The hash GROUP BY of the Rust engine, see {@code qdbr/src/kernel/group.rs}: every object is an address. The drivers
 * group the rows that they take, each in a driver of its own, and bring the groups together in rounds of tasks; then
 * readers return the groups, part by part. What a specification makes may outlive it; a grouping outlives whatever reads
 * it.
 */
public final class NativeGroups {
    public static final int CALL_ARGS_OFFSET = 8;
    public static final int CALL_ARG_COUNT_OFFSET = 16;
    /** The BOOLEAN column with the condition of the call's FILTER, or -1. */
    public static final int CALL_CONDITION_OFFSET = 40;
    /** The code of the function, see {@link NativeAggregates#function}. */
    public static final int CALL_FUNCTION_OFFSET = 0;
    public static final int CALL_PARAMS_OFFSET = 24;
    public static final int CALL_PARAM_COUNT_OFFSET = 32;
    public static final int CALL_POSITION_OFFSET = 44;
    public static final int CALL_RESULT_OFFSET = 4;
    public static final int CALL_SIZE = 48;
    public static final int INPUT_COLUMNS_OFFSET = 0;
    public static final int INPUT_COLUMN_COUNT_OFFSET = 8;
    /** The place of the first row in the order of the input, of which each driver sees its part. */
    public static final int INPUT_FIRST_TOKEN_OFFSET = 32;
    /** A byte for each column, 1 for one whose texts stay where they are for as long as the groups, or 0 for none. */
    public static final int INPUT_LASTING_OFFSET = 40;
    public static final int INPUT_ROWS_OFFSET = 16;
    public static final int INPUT_SIZE = 48;
    public static final int SPEC_CALLS_OFFSET = 24;
    public static final int SPEC_CALL_COUNT_OFFSET = 32;
    /** 1 when the rows of a stream come from the last one of their table on, else 0. */
    public static final int SPEC_IS_BACKWARD_OFFSET = 40;
    public static final int SPEC_KEYS_OFFSET = 0;
    public static final int SPEC_KEY_COUNT_OFFSET = 8;
    /** The number of the first keys that order the rows, see {@link NativeStreamGroups}. */
    public static final int SPEC_ORDERED_COUNT_OFFSET = 16;
    public static final int SPEC_SIZE = 48;
    /** Return value of {@link #mergeWorker} when a fused consumer recorded a cell error. */
    public static final int MERGE_FAILED_CELL = 1;
    /** Return value of {@link #mergeWorker} when a bounded merge or fused-finish quantum yielded for cancellation checks. */
    public static final int MERGE_NOT_DONE = 2;
    /** Return value of {@link #nextRoundStep} when a fused consumer recorded a cell error. */
    public static final int ROUND_FAILED_CELL = -2;
    /** Return value of {@link #nextRoundStep} when a bounded merge quantum yielded for cancellation checks. */
    public static final int ROUND_NOT_DONE = -1;
    /** Return value of {@link #frozenPrefilterScan} when an absent column's NULL matches all rows. */
    public static final int PREFILTER_SCAN_MATCH_ALL = -2;
    /** Return value of {@link #frozenPrefilterScan} when the prefilter cannot evaluate the supplied column. */
    public static final int PREFILTER_SCAN_UNSUPPORTED = -1;
    private static final MethodHandle BEGIN = NativeCalls.bind("qdb_group_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BEGIN_PART = NativeCalls.bindGetter("qdb_group_reader_begin", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BYPASSED_ROWS = NativeCalls.bindGetter("qdb_group_bypassed_rows", JAVA_LONG);
    private static final MethodHandle COUNT = NativeCalls.bindGetter("qdb_group_count", JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_group_create", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_COUNT_ONLY = NativeCalls.bind("qdb_group_create_count_only", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_DRIVER = NativeCalls.bind("qdb_group_create_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_OUTER_AGG = NativeCalls.bind("qdb_group_create_outer_agg", JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_READER = NativeCalls.bind("qdb_group_create_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPEC = NativeCalls.bind("qdb_group_create_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_TOPN = NativeCalls.bind("qdb_group_create_topn", JAVA_LONG,
            JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_group_destroy", null, JAVA_LONG);
    private static final MethodHandle DESTROY_DRIVER = NativeCalls.bind("qdb_group_destroy_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_READER = NativeCalls.bind("qdb_group_destroy_reader", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPEC = NativeCalls.bind("qdb_group_destroy_spec", null, JAVA_LONG);
    private static final MethodHandle END_ADMISSION = NativeCalls.bind("qdb_group_end_admission", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FAILURE = NativeCalls.bindGetter("qdb_group_failure", JAVA_LONG);
    private static final MethodHandle FETCH = NativeCalls.bind("qdb_group_reader_fetch", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH = NativeCalls.bind("qdb_group_finish", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FREE_PART = NativeCalls.bind("qdb_group_free_part", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FROZEN_PREFILTER_COL = NativeCalls.bindGetter("qdb_group_frozen_prefilter_col", JAVA_LONG);
    private static final MethodHandle FROZEN_PREFILTER_SCAN = NativeCalls.bind(
            "qdb_group_frozen_prefilter_scan",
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
    private static final MethodHandle FUSED_FAILURE = NativeCalls.bindGetter("qdb_group_fused_failure", JAVA_LONG);
    private static final MethodHandle IS_ADMISSION_DECIDED = NativeCalls.bindGetter("qdb_group_is_admission_decided", JAVA_LONG);
    private static final MethodHandle KEEP_TEXTS = NativeCalls.bind("qdb_group_reader_keep_texts", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle MERGE = NativeCalls.bind("qdb_group_merge", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle MERGE_WORKER = NativeCalls.bind("qdb_group_merge_worker", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_group_reader_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_ROUND = NativeCalls.bind("qdb_group_next_round", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_ROUND_STEP = NativeCalls.bind("qdb_group_next_round_step", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle OUTER_READ = NativeCalls.bind("qdb_group_outer_read", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PARTS = NativeCalls.bindGetter("qdb_group_parts", JAVA_LONG);
    private static final MethodHandle PART_BYTES = NativeCalls.bind("qdb_group_part_bytes", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_group_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW = NativeCalls.bind("qdb_group_renew", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle RENEW_DRIVER = NativeCalls.bind("qdb_group_renew_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_OUTER_AGG = NativeCalls.bind("qdb_group_renew_outer_agg", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_READER = NativeCalls.bind("qdb_group_renew_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_TOPN = NativeCalls.bind("qdb_group_renew_topn", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SET_ADMISSION_CAP = NativeCalls.bind("qdb_group_set_admission_cap", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SET_EXPECTED_ROWS = NativeCalls.bind("qdb_group_set_expected_rows", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SET_EXPECTED_ROWS_FILTERED = NativeCalls.bind("qdb_group_set_expected_rows_filtered", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle SET_KEY_CARDINALITY_BOUND = NativeCalls.bind("qdb_group_set_key_cardinality_bound", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle TEXT_BYTES = NativeCalls.bindGetter("qdb_group_text_bytes", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle TOPN_READ = NativeCalls.bind("qdb_group_topn_read", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle TOPN_ROWS = NativeCalls.bindGetter("qdb_group_topn_rows", JAVA_LONG);

    private NativeGroups() {
    }

    /**
     * The rows that follow are those of a morsel, numbered in the order of the input. Without keys the results of the
     * morsels add up in that order, so the digits of a sum do not depend on the drivers.
     */
    public static void begin(long driver, long morsel) {
        try {
            NativeCalls.check((long) BEGIN.invokeExact(driver, morsel));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Starts to read a part of the groups. */
    public static void beginPart(long reader, long part) {
        try {
            NativeCalls.check((long) BEGIN_PART.invokeExact(reader, part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Total rows across finished drivers that bypassed local pre-aggregation via adaptive skip.
     */
    public static long bypassedRows(long grouping) {
        try {
            return NativeCalls.check((long) BYPASSED_ROWS.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The total number of distinct groups in {@code grouping}, once every merge round ended.
     */
    public static long count(long grouping) {
        try {
            return NativeCalls.check((long) COUNT.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@code expectedGroups}: the groups there may be, or 0; {@code priorBits}: the bits of the hash that all of the rows
     * share.
     */
    public static long create(long spec, long allocator, int driverCount, long expectedGroups, int priorBits) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(spec, allocator, driverCount, expectedGroups, priorBits));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Creates a count-only grouping (keys without aggregates) that counts distinct groups without retaining partitions.
     */
    public static long createCountOnly(long spec, long allocator, int driverCount, long expectedGroups, int priorBits) {
        try {
            return NativeCalls.check((long) CREATE_COUNT_ONLY.invokeExact(spec, allocator, driverCount, expectedGroups, priorBits));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Creates a keyed grouping whose partition merges stream directly into a bounded Top-N sort and destroy each partition.
     */
    public static long createTopN(
            long spec,
            long orderDesc,
            long colDicts,
            int colDictCount,
            long allocator,
            int driverCount,
            long expectedGroups,
            int priorBits
    ) {
        try {
            return NativeCalls.check((long) CREATE_TOPN.invokeExact(
                    spec, orderDesc, colDicts, (long) colDictCount, allocator, driverCount, expectedGroups, priorBits
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Creates a keyed grouping whose partition merges stream directly into an unkeyed outer aggregate and destroy each partition.
     */
    public static long createOuterAgg(
            long spec,
            long outerSpec,
            long inputMap,
            int inputMapCount,
            long colDicts,
            int colDictCount,
            long allocator,
            int driverCount,
            long expectedGroups,
            int priorBits
    ) {
        try {
            return NativeCalls.check((long) CREATE_OUTER_AGG.invokeExact(
                    spec, outerSpec, inputMap, (long) inputMapCount, colDicts, (long) colDictCount,
                    allocator, driverCount, expectedGroups, priorBits
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createDriver(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_DRIVER.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** The batches that it writes name no dictionary for their SYMBOL columns. */
    /** A reader of the columns at the places {@code picked} among the keys and the results, or of all for null. */
    public static long createReader(long spec, @Nullable IntList picked, long allocator) {
        final int count = picked != null ? picked.size() : 0;
        // no column is not every column
        final long size = picked != null ? Math.max(count, 1L) * Integer.BYTES : 0;
        final long address = size > 0 ? Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT) : 0;
        try {
            for (int i = 0; i < count; i++) {
                Unsafe.putInt(address + (long) i * Integer.BYTES, picked.getQuick(i));
            }
            return NativeCalls.check((long) CREATE_READER.invokeExact(spec, address, (long) count, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /** The specification that the {@link #SPEC_SIZE description} asks for, which the call reads. */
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
     * Ends Phase 1 admission early (transitioning admitting to uncapped full-parallel while keeping a frozen key set
     * untouched).
     */
    public static void endAdmission(long grouping) {
        try {
            NativeCalls.check((long) END_ADMISSION.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error of the cell that failed the last {@link #push}, see {@link NativeExpressions#cellError}.
     */
    public static long failure(long driver) {
        try {
            return NativeCalls.check((long) FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the groups added to {@code fetch}, see {@link NativeRowFetch}, to {@code batch}, by a reader of the calling
     * thread. The locator of a group has its part in place of a frame, and its place among those that the reader
     * returns of the part.
     */
    public static void fetch(long reader, long grouping, long fetch, long batch) {
        try {
            NativeCalls.check((long) FETCH.invokeExact(reader, grouping, fetch, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Ends the input of a driver, and returns the number of its groups. Threads may do so at once. */
    public static long finish(long grouping, long driver) {
        try {
            return NativeCalls.check((long) FINISH.invokeExact(grouping, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Frees part {@code part} of the groups, which nobody reads any longer, before the grouping ends. Threads may free
     * different parts at once, and others read any other part. The parts of groups that lie in a single table stay.
     */
    public static void freePart(long grouping, int part) {
        try {
            NativeCalls.check((long) FREE_PART.invokeExact(grouping, (long) part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the first cell error recorded by a fused consumer, see {@link NativeExpressions#cellError}, or 0.
     */
    public static long fusedFailure(long grouping) {
        try {
            return NativeCalls.check((long) FUSED_FAILURE.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether Phase 1 admission has decided (frozen or disabled) for {@code grouping}.
     */
    public static boolean isAdmissionDecided(long grouping) {
        try {
            return NativeCalls.check((long) IS_ADMISSION_DECIDED.invokeExact(grouping)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Runs a task of the round to its end, on any thread, with a driver that no other thread uses. */
    public static void merge(long grouping, long driver, long task) {
        try {
            NativeCalls.check((long) MERGE.invokeExact(grouping, driver, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Runs one cooperative step of a task of the round on worker slot {@code workerId}, with a driver that no other
     * thread uses. Returns 0 when done, {@link #MERGE_FAILED_CELL} when a fused consumer recorded a cell error, or
     * {@link #MERGE_NOT_DONE} when a bounded merge or fused-finish quantum yielded for cancellation checks.
     */
    public static int mergeWorker(long grouping, long driver, long task, int workerId) {
        try {
            return (int) NativeCalls.check((long) MERGE_WORKER.invokeExact(grouping, driver, task, workerId));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the single-row result of a fused unkeyed outer aggregate into {@code batch}. Aggregate finalization
     * errors travel on per-column {@code ColumnDesc.errors} in {@code batch}.
     */
    public static void outerRead(long grouping, long batch) {
        try {
            NativeCalls.check((long) OUTER_READ.invokeExact(grouping, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Writes the next groups of the part to {@code batch}, see {@link NativeRowBatch}, and returns the progress. */
    public static int next(long reader, long grouping, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT.invokeExact(reader, grouping, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Plans the next round, once every driver finished and every task of the last round ended, and returns its number
     * of tasks, or 0 once the groups are complete.
     */
    public static int nextRound(long grouping) {
        try {
            return (int) NativeCalls.check((long) NEXT_ROUND.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Bounded cooperative step of {@link #nextRound}: returns {@link #ROUND_NOT_DONE} when a single-threaded merge
     * quantum yielded for cancellation checks, 0 when groups are complete, or a positive task count for the next round.
     */
    public static int nextRoundStep(long grouping) {
        try {
            return (int) NativeCalls.check((long) NEXT_ROUND_STEP.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes that {@link #freePart} frees for all parts, once the groups are complete.
     */
    public static long partBytes(long grouping) {
        try {
            return NativeCalls.check((long) PART_BYTES.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** The parts in which readers take the groups, once they are complete. */
    public static int partCount(long grouping) {
        try {
            return (int) NativeCalls.check((long) PARTS.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Groups the rows that the {@link #INPUT_SIZE description} at {@code input} names, and returns the progress: whether a
     * cell {@link #failure failed}.
     */
    public static int push(long grouping, long driver, long input) {
        try {
            return (int) NativeCalls.check((long) PUSH.invokeExact(grouping, driver, input));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a grouping, whose groups go, as {@link #create} would for {@code driverCount} drivers. It keeps its memory for
     * the next execution, but for {@code excess} bytes, or all that it has. {@link #renewDriver} does the same for each of
     * its drivers then, and {@link #renewReader} for a reader.
     */
    public static void renew(long grouping, int driverCount, long excess) {
        try {
            NativeCalls.check((long) RENEW.invokeExact(grouping, driverCount, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewDriver(long driver, long grouping, long excess) {
        try {
            NativeCalls.check((long) RENEW_DRIVER.invokeExact(driver, grouping, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewReader(long reader, long excess) {
        try {
            NativeCalls.check((long) RENEW_READER.invokeExact(reader, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Renews a fused Top-N grouping with fresh order description and column dictionaries. */
    public static void renewTopN(long grouping, int driverCount, long excess, long orderDesc, long colDicts, int colDictCount) {
        try {
            NativeCalls.check((long) RENEW_TOPN.invokeExact(grouping, driverCount, excess, orderDesc, colDicts, (long) colDictCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Renews a fused outer-aggregate grouping with fresh column dictionaries. */
    public static void renewOuterAgg(long grouping, int driverCount, long excess, long colDicts, int colDictCount) {
        try {
            NativeCalls.check((long) RENEW_OUTER_AGG.invokeExact(grouping, driverCount, excess, colDicts, (long) colDictCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Writes {@code rowCount} rows starting at {@code from} of a fused Top-N result into {@code batch}. */
    public static void topNRead(long grouping, long from, int rowCount, long batch) {
        try {
            NativeCalls.check((long) TOPN_READ.invokeExact(grouping, from, (long) rowCount, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Returns the number of surviving rows in a fused Top-N result, once complete. */
    public static long topNRows(long grouping) {
        try {
            return NativeCalls.check((long) TOPN_ROWS.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Returns the input batch column index of the active frozen SIMD prefilter, or {@code -1} when
     * not frozen or when all keys are variable-width / boolean.
     */
    public static int frozenPrefilterColumn(long grouping) {
        try {
            return (int) NativeCalls.check((long) FROZEN_PREFILTER_COL.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Scans {@code rows} contiguous fixed-width values at {@code dataAddr} (or canonical NULL when
     * {@code isAbsent} is true) through the immutable frozen SIMD prefilter, writing strictly
     * ascending matching row offsets into {@code outRowsAddr} (capacity at least {@code rows + 64}).
     */
    public static int frozenPrefilterScan(
            long grouping,
            long dataAddr,
            long dataSize,
            int columnType,
            int rows,
            boolean isAbsent,
            long outRowsAddr,
            long outCap
    ) {
        try {
            return (int) NativeCalls.check((long) FROZEN_PREFILTER_SCAN.invokeExact(
                    grouping,
                    dataAddr,
                    dataSize,
                    columnType,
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
     * Configures the probe-only admission cap ({@code 1..=4_096}) for unordered {@code GROUP BY ... LIMIT N},
     * or {@code 0} to disable capping.
     */
    public static void setAdmissionCap(long grouping, long cap) {
        try {
            NativeCalls.check((long) SET_ADMISSION_CAP.invokeExact(grouping, cap));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Supplies the estimated total input rows across all drivers (0 when unknown). */
    public static void setExpectedRows(long grouping, long expectedRows) {
        try {
            NativeCalls.check((long) SET_EXPECTED_ROWS.invokeExact(grouping, expectedRows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Supplies the estimated total input rows across all drivers and notes whether {@code expectedRows} is an
     * unfiltered scan bound above a filter stage so drivers scale it by observed filter selectivity.
     */
    public static void setExpectedRowsFiltered(long grouping, long expectedRows, boolean isFiltered) {
        try {
            NativeCalls.check((long) SET_EXPECTED_ROWS_FILTERED.invokeExact(grouping, expectedRows, isFiltered ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Supplies a known upper bound on distinct group keys (for example, a static {@code SYMBOL} dictionary size plus
     * one for {@code NULL}), or 0 when unknown.
     */
    public static void setKeyCardinalityBound(long grouping, long bound) {
        try {
            NativeCalls.check((long) SET_KEY_CARDINALITY_BOUND.invokeExact(grouping, bound));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /** Configures whether {@code reader} copies external VARCHAR texts into each output batch. */
    public static void setKeepTexts(long reader, boolean isKeepingTexts) {
        try {
            NativeCalls.check((long) KEEP_TEXTS.invokeExact(reader, isKeepingTexts ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes of the results of call {@code call} across all groups of {@code grouping}, once the groups are complete.
     */
    public static long textBytes(long grouping, long call) {
        try {
            return NativeCalls.check((long) TEXT_BYTES.invokeExact(grouping, call));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
