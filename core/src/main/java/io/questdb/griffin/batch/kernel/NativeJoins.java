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
 * The hash join of the Rust engine, see {@code qdbr/src/kernel/join.rs}: every object is an address. The drivers of the
 * build side keep its rows, each in a driver of its own, and bring them together in rounds of tasks; then the drivers
 * of the probing side look their batches up, each in a probe of its own, and once the last of them ended, readers return
 * the build rows that the join returns by whether they matched, unit by unit. What a specification makes may outlive it;
 * a build outlives whatever reads it.
 */
public final class NativeJoins {
    /**
     * The residual, which reads both sides, decides which rows have no match.
     */
    public static final int EXTENSION_BY_BOTH = 1;
    /**
     * As above, by a residual that reads the build side alone.
     */
    public static final int EXTENSION_BY_BUILD = 3;
    /**
     * A row that no key matches is one without a match.
     */
    public static final int EXTENSION_BY_KEYS = 0;
    /**
     * As above, by a residual that reads the probing side alone.
     */
    public static final int EXTENSION_BY_PROBE = 2;
    public static final int KIND_ANTI = 5;
    /**
     * The build rows without a match, which the readers return.
     */
    public static final int KIND_BUILD_ANTI = 8;
    /**
     * The build rows that match, which the readers return.
     */
    public static final int KIND_BUILD_SEMI = 7;
    public static final int KIND_FULL = 3;
    public static final int KIND_INNER = 0;
    /**
     * The probing rows without a match come with NULL build columns.
     */
    public static final int KIND_LEFT = 1;
    /**
     * The build rows without a match come last, from the readers.
     */
    public static final int KIND_RIGHT = 2;
    public static final int KIND_SEMI = 4;
    public static final int PAIR_COLUMN_INDEX_OFFSET = 4;
    public static final int PAIR_COLUMN_IS_BUILD_OFFSET = 0;
    public static final int PAIR_COLUMN_SIZE = 8;
    public static final int SPEC_DEFERRED_COUNT_OFFSET = 112;
    public static final int SPEC_DEFERRED_OFFSET = 104;
    public static final int SPEC_EXTENSION_OFFSET = 4;
    public static final int SPEC_EXTREMES_OFFSET = 88;
    public static final int SPEC_IS_COUNTING_OFFSET = 12;
    public static final int SPEC_IS_MARKED_OFFSET = 8;
    /**
     * Whether the rows follow those of the probing batch, for a join without keys: any other does so anyway.
     */
    public static final int SPEC_IS_ORDERED_OFFSET = 96;
    public static final int SPEC_KEYS_OFFSET = 16;
    public static final int SPEC_KEY_COUNT_OFFSET = 24;
    public static final int SPEC_KIND_OFFSET = 0;
    /**
     * Whether the build rows have numbers for the deferred columns where their keys lie near each other too.
     */
    public static final int SPEC_NUMBERS_NEAR_KEYS_OFFSET = 120;
    public static final int SPEC_OUTPUT_COUNT_OFFSET = 56;
    public static final int SPEC_OUTPUT_OFFSET = 48;
    public static final int SPEC_PAIRED_OFFSET = 80;
    public static final int SPEC_RESIDUAL_COUNT_OFFSET = 72;
    public static final int SPEC_RESIDUAL_OFFSET = 64;
    public static final int SPEC_SIZE = 128;
    public static final int SPEC_STORED_COUNT_OFFSET = 40;
    public static final int SPEC_STORED_OFFSET = 32;
    /**
     * Return value of {@link #nextRoundStep} when a bounded planning quantum yielded for cancellation checks.
     */
    public static final int ROUND_NOT_DONE = -1;
    private static final MethodHandle BEGIN = NativeCalls.bind("qdb_join_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle BEGIN_UNIT = NativeCalls.bind("qdb_join_reader_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BUILD_FAILURE = NativeCalls.bind("qdb_join_build_failure", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_BUILD = NativeCalls.bind("qdb_join_create_build", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_BUILD_DRIVER = NativeCalls.bind("qdb_join_create_build_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_NUMBERED_READER = NativeCalls.bind("qdb_join_create_numbered_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_PROBE = NativeCalls.bind("qdb_join_create_probe", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle CREATE_READER = NativeCalls.bind("qdb_join_create_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_SPEC = NativeCalls.bind("qdb_join_create_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY_BUILD = NativeCalls.bind("qdb_join_destroy_build", null, JAVA_LONG);
    private static final MethodHandle DESTROY_BUILD_DRIVER = NativeCalls.bind("qdb_join_destroy_build_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_NUMBERED_READER = NativeCalls.bind("qdb_join_destroy_numbered_reader", null, JAVA_LONG);
    private static final MethodHandle DESTROY_PROBE = NativeCalls.bind("qdb_join_destroy_probe", null, JAVA_LONG);
    private static final MethodHandle DESTROY_READER = NativeCalls.bind("qdb_join_destroy_reader", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPEC = NativeCalls.bind("qdb_join_destroy_spec", null, JAVA_LONG);
    private static final MethodHandle DROP_ROW_NUMBERS = NativeCalls.bind("qdb_join_drop_row_numbers", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH = NativeCalls.bind("qdb_join_finish", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FREE_PART = NativeCalls.bind("qdb_join_free_part", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FREE_PART_COUNT = NativeCalls.bindGetter("qdb_join_free_parts", JAVA_LONG);
    private static final MethodHandle HAS_UNIQUE_KEYS = NativeCalls.bindGetter("qdb_join_has_unique_keys", JAVA_LONG);
    private static final MethodHandle IS_DONE_EARLY = NativeCalls.bindGetter("qdb_join_is_done_early", JAVA_LONG);
    private static final MethodHandle MERGE = NativeCalls.bind("qdb_join_merge", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT = NativeCalls.bind("qdb_join_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_ROUND = NativeCalls.bind("qdb_join_next_round", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle NEXT_ROUND_STEP = NativeCalls.bind("qdb_join_next_round_step", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle PAIRS = NativeCalls.bindGetter("qdb_join_pairs", JAVA_LONG);
    private static final MethodHandle PART_BYTES = NativeCalls.bindGetter("qdb_join_part_bytes", JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_join_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READ_NUMBERED = NativeCalls.bind("qdb_join_read_numbered", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle READ_UNIT = NativeCalls.bind("qdb_join_reader_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_BUILD = NativeCalls.bind("qdb_join_renew_build", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_BUILD_DRIVER = NativeCalls.bind("qdb_join_renew_build_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_PROBE = NativeCalls.bind("qdb_join_renew_probe", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_READER = NativeCalls.bind("qdb_join_renew_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RESOLVE = NativeCalls.bind("qdb_join_resolve", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle ROW_COUNT = NativeCalls.bindGetter("qdb_join_build_rows", JAVA_LONG);
    private static final MethodHandle ROW_NUMBERS = NativeCalls.bindGetter("qdb_join_row_numbers", JAVA_LONG);
    private static final MethodHandle UNITS = NativeCalls.bindGetter("qdb_join_units", JAVA_LONG);

    private NativeJoins() {
    }

    /**
     * Takes a batch of the probing side, whose columns stay where they are until the caller has read the output of the
     * call that ends the batch.
     */
    public static void begin(long probe, long build, long columns, int columnCount, int rowCount) {
        try {
            NativeCalls.check((long) BEGIN.invokeExact(probe, build, columns, columnCount, rowCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Starts to read a unit of the build rows, once every probe ended.
     */
    public static void beginUnit(long reader, long build, long unit) {
        try {
            NativeCalls.check((long) BEGIN_UNIT.invokeExact(reader, build, unit));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error of a key that failed the last {@link #push}, see {@link NativeExpressions#cellError}.
     */
    public static long buildFailure(long driver) {
        try {
            return NativeCalls.check((long) BUILD_FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@code expectedRows}: the rows the build may have, or 0; {@code priorBits}: the bits of the hash that all of its
     * rows share.
     */
    public static long createBuild(long spec, long allocator, long expectedRows, int priorBits) {
        try {
            return NativeCalls.check((long) CREATE_BUILD.invokeExact(spec, allocator, expectedRows, priorBits));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createBuildDriver(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_BUILD_DRIVER.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * What reads columns of the build rows of {@code spec} by the numbers of the rows, on one thread. {@code columns}: the
     * address of {@code count} INTs, places among the stored columns.
     */
    public static long createNumberedReader(long spec, long columns, long count, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_NUMBERED_READER.invokeExact(spec, columns, count, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@code isObserved}: Java evaluates the residual, and others can tell for which pairs, so that the kernel asks for no
     * pair in advance.
     */
    public static long createProbe(long spec, boolean isObserved, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_PROBE.invokeExact(spec, isObserved ? 1 : 0, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createReader(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_READER.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The specification that the {@link #SPEC_SIZE description} asks for, which the call reads.
     */
    public static long createSpec(long description, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPEC.invokeExact(description, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyBuild(long build) {
        try {
            DESTROY_BUILD.invokeExact(build);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyBuildDriver(long driver) {
        try {
            DESTROY_BUILD_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyNumberedReader(long reader) {
        try {
            DESTROY_NUMBERED_READER.invokeExact(reader);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyProbe(long probe) {
        try {
            DESTROY_PROBE.invokeExact(probe);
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
     * Has the output go with the deferred columns and no numbers, whatever {@link #rowNumbers} told. Every thread that goes on
     * to read the build calls it first.
     */
    public static void dropRowNumbers(long build) {
        try {
            NativeCalls.check((long) DROP_ROW_NUMBERS.invokeExact(build));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input of a driver of the build side. Threads may do so at once.
     */
    public static void finish(long build, long driver) {
        try {
            NativeCalls.check((long) FINISH.invokeExact(build, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Frees bulk part {@code part} of a completed build after all probes and readers stop.
     */
    public static void freePart(long build, long part) {
        try {
            NativeCalls.check((long) FREE_PART.invokeExact(build, part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Number of independently freeable bulk parts in a completed build, or 0 before completion.
     */
    public static long freePartCount(long build) {
        try {
            return NativeCalls.check((long) FREE_PART_COUNT.invokeExact(build));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether no two rows of the build have equal keys, where a join reads its rows.
     */
    public static boolean hasUniqueKeys(long build) {
        try {
            return NativeCalls.check((long) HAS_UNIQUE_KEYS.invokeExact(build)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether the join returns nothing, whatever probes the build.
     */
    public static boolean isDoneEarly(long build) {
        try {
            return NativeCalls.check((long) IS_DONE_EARLY.invokeExact(build)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Runs a task of the round to its end, on any thread, with a driver that no other thread uses.
     */
    public static void merge(long build, long driver, long task) {
        try {
            NativeCalls.check((long) MERGE.invokeExact(build, driver, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows of the batch to {@code batch}, see {@link NativeRowBatch}, and returns the progress. {@code
     * residual}: the state of the expression that decides the pairs, or 0 when there is none, or when Java evaluates
     * it. The probe tests no more pairs once it has {@code enoughRows} rows, or enough for a batch.
     */
    public static int next(long probe, long build, long residual, long enoughRows, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT.invokeExact(probe, build, residual, enoughRows, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Plans the next round, once every driver finished and every task of the last round ended, and returns its number
     * of tasks, or 0 once the build is complete. {@code dictionaries} has the address of the dictionary of each column
     * of a build batch, or 0. {@code symbolMaps} has {@link NativeTimeJoins#SYMBOL_MAP_SIZE} bytes per key column, or 0
     * when {@code keyCount == 0}. At most {@code drivers} drivers run tasks at once.
     */
    public static int nextRound(long build, long dictionaries, int columnCount, int drivers) {
        return nextRound(build, dictionaries, columnCount, 0, 0, drivers);
    }

    public static int nextRound(long build, long dictionaries, int columnCount, long symbolMaps, int keyCount, int drivers) {
        try {
            return (int) NativeCalls.check((long) NEXT_ROUND.invokeExact(build, dictionaries, columnCount, symbolMaps, keyCount, drivers));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Bounded cooperative step of {@link #nextRound}: returns {@link #ROUND_NOT_DONE} when a planning quantum
     * yielded for cancellation checks, 0 once the build is complete, or a positive task count for the next round.
     */
    public static int nextRoundStep(long build, long dictionaries, int columnCount, long symbolMaps, int keyCount, int drivers) {
        try {
            return (int) NativeCalls.check((long) NEXT_ROUND_STEP.invokeExact(build, dictionaries, columnCount, symbolMaps, keyCount, drivers));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The batch of pairs that {@link NativeRowBatch#PROGRESS_EVALUATE} asks Java to test.
     */
    public static long pairs(long probe) {
        try {
            return NativeCalls.check((long) PAIRS.invokeExact(probe));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Total bulk native bytes held across all freeable parts of a completed build.
     */
    public static long partBytes(long build) {
        try {
            return NativeCalls.check((long) PART_BYTES.invokeExact(build));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Keeps the rows of a batch of the build side, and returns whether no key failed. {@code lasting} has a byte for
     * each column, not 0 where its texts stay as long as the build.
     */
    public static boolean push(long build, long driver, long columns, int columnCount, long rowCount, long lasting) {
        try {
            return NativeCalls.check((long) PUSH.invokeExact(build, driver, columns, columnCount, rowCount, lasting)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Adds the columns of {@code reader} to the rows of {@code batch}, behind its own: the values of the build rows whose
     * numbers the rows have in column {@code column}.
     */
    public static void readNumbered(long reader, long build, long batch, int column) {
        try {
            NativeCalls.check((long) READ_NUMBERED.invokeExact(reader, build, batch, column));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the next rows of the unit to {@code batch}, and returns the progress.
     */
    public static int readUnit(long reader, long build, long batch) {
        try {
            return (int) NativeCalls.check((long) READ_UNIT.invokeExact(reader, build, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a build, whose rows go, as {@link #createBuild} would for {@code expectedRows}. It keeps its memory for the next
     * execution, but for {@code excess} bytes, or all that it has. {@link #renewBuildDriver} does the same for its drivers
     * then, and {@link #renewProbe} for a probe.
     */
    public static void renewBuild(long build, long expectedRows, long excess) {
        try {
            NativeCalls.check((long) RENEW_BUILD.invokeExact(build, expectedRows, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewBuildDriver(long driver, long build, long excess) {
        try {
            NativeCalls.check((long) RENEW_BUILD_DRIVER.invokeExact(driver, build, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewProbe(long probe, long excess) {
        try {
            NativeCalls.check((long) RENEW_PROBE.invokeExact(probe, excess));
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

    /**
     * Tells the positions of the pairs that pass, in ascending order, and the errors of those that fail.
     */
    public static void resolve(long probe, long build, long passing, int passingCount, long errors, long errorCount) {
        try {
            NativeCalls.check((long) RESOLVE.invokeExact(probe, build, passing, passingCount, errors, errorCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The rows of a complete build.
     */
    public static long rowCount(long build) {
        try {
            return NativeCalls.check((long) ROW_COUNT.invokeExact(build));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number after the last one of a row of a complete build, or 0 when the output has the values of the deferred
     * columns and not the number in their place.
     */
    public static long rowNumbers(long build) {
        try {
            return NativeCalls.check((long) ROW_NUMBERS.invokeExact(build));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The units in which readers take the build rows.
     */
    public static long units(long build) {
        try {
            return NativeCalls.check((long) UNITS.invokeExact(build));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
