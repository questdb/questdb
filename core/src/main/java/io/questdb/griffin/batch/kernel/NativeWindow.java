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
 * The window functions of the batch engine, qdbr's window kernel. Java schedules every call. An address a call takes is
 * read only during the call, unless the call says otherwise. A failed call throws a {@code CairoException}, flagged out of
 * memory when the allocator refused.
 * <p>
 * <b>Objects.</b> A specification, one per plan, names the PARTITION BY that all its calls share, the columns the rows
 * keep, the orders and the calls. {@link #isStream} tells whether every call can be computed as its input arrives.
 * <ul>
 * <li>A stream, one per execution, then returns the rows of a batch with the results after them, see
 * {@link #pushStream}. Any number of threads run it together, each as one of its <i>drivers</i>, see
 * {@link #beginStream}.</li>
 * <li>Otherwise an execution collects the rows of all drivers first. Each thread has a driver.</li>
 * </ul>
 * <b>An execution</b> goes through these phases. Calls of one phase may overlap if they name different drivers, run
 * different calls or use different readers.
 * <ol>
 * <li>{@link #push} the batches of each driver, then {@link #finish} the driver.</li>
 * <li>{@link #nextRound}, alone, returns the number of calls of the next round, whose numbers {@link #run} takes, each
 * once, on any of these drivers. A round of no calls is the last.</li>
 * <li>{@link #beginPart} and {@link #nextRows} read the parts of the result, of which there are {@link #partCount},
 * each with a reader. Parts, and the rows in them, follow each other in the order of the tokens of the input.</li>
 * </ol>
 * <b>Results.</b> A call that takes an address {@code batch} writes its output to that {@link NativeRowBatch}, and returns
 * one of its {@code PROGRESS_} constants. The columns of a stream are the kept ones, which are those of its input, and then
 * the results of the calls. Those of a reader are the ones among them that it names, and are valid as long as the
 * execution.
 */
public final class NativeWindow {
    // a call: ints, the code of its function (see familyOf) and the type of its result; the kept columns that it reads,
    // ints; its constants, longs; its frame, lo and hi as 256-bit little-endian unsigned magnitudes (4 longs each);
    // frame mode, lo bound kind, hi bound kind and exclusion mode as bytes; IGNORE NULLS; the order it runs in; and
    // where an error of the call points at in the query
    public static final byte BOUND_CURRENT_ROW = 2;
    public static final byte BOUND_FOLLOWING = 3;
    public static final byte BOUND_PRECEDING = 1;
    public static final byte BOUND_UNBOUNDED_FOLLOWING = 4;
    public static final byte BOUND_UNBOUNDED_PRECEDING = 0;
    public static final int CALL_ARGS_OFFSET = 8;
    public static final int CALL_ARG_COUNT_OFFSET = 16;
    public static final int CALL_EXCLUSION_OFFSET = 107;
    public static final int CALL_FAMILY_OFFSET = 0;
    public static final int CALL_FRAME_MODE_OFFSET = 104;
    public static final int CALL_HI_KIND_OFFSET = 106;
    public static final int CALL_HI_OFFSET = 72;
    public static final int CALL_IS_IGNORING_NULLS_OFFSET = 108;
    public static final int CALL_LO_KIND_OFFSET = 105;
    public static final int CALL_LO_OFFSET = 40;
    public static final int CALL_ORDER_OFFSET = 112;
    public static final int CALL_PARAMS_OFFSET = 24;
    public static final int CALL_PARAM_COUNT_OFFSET = 32;
    public static final int CALL_POSITION_OFFSET = 116;
    public static final int CALL_RESULT_OFFSET = 4;
    public static final int CALL_SIZE = 120;
    public static final byte EXCLUSION_CURRENT_ROW = 1;
    public static final byte EXCLUSION_GROUP = 2;
    public static final byte EXCLUSION_NO_OTHERS = 0;
    public static final byte EXCLUSION_TIES = 3;
    public static final byte FRAME_MODE_GROUPS = 2;
    public static final byte FRAME_MODE_LEGACY_TIME_RANGE = 3;
    public static final byte FRAME_MODE_RANGE = 1;
    public static final byte FRAME_MODE_ROWS = 0;
    // a batch: the descriptors of its columns; its rows; the place of the first one in the order of the input, from which
    // those of the others count up, where no other batch has one; and a byte for each column that is not 0 when its values
    // stay until the execution ends, so that nobody copies them, or 0 when none do
    public static final int INPUT_COLUMNS_OFFSET = 0;
    public static final int INPUT_COLUMN_COUNT_OFFSET = 8;
    public static final int INPUT_FIRST_TOKEN_OFFSET = 24;
    public static final int INPUT_LASTING_OFFSET = 32;
    public static final int INPUT_OWNERS_OFFSET = 40;
    public static final int INPUT_ROWS_OFFSET = 16;
    public static final int INPUT_SIZE = 48;
    // a kept column: the column of the input, its type, and whether a reader puts it out
    public static final int KEPT_COLUMN_OFFSET = 0;
    public static final int KEPT_IS_OUTPUT_OFFSET = 8;
    public static final int KEPT_SIZE = 12;
    public static final int KEPT_TYPE_OFFSET = 4;
    // an order: the keys of its ORDER BY, laid out as those of NativeSort with places in the list of kept columns, none for
    // the order of the input; ints, how many leading keys the input delivers (+n forward, -n reverse, 0 none), and whether
    // floating point keys that differ are never peers, where otherwise those within the tolerance of a comparison in SQL are
    public static final int ORDER_DELIVERED_KEYS_OFFSET = 16;
    public static final int ORDER_HAS_EXACT_PEERS_OFFSET = 20;
    public static final int ORDER_KEYS_OFFSET = 0;
    public static final int ORDER_KEY_COUNT_OFFSET = 8;
    public static final int ORDER_SIZE = 24;
    // the most rows of a part of a result
    public static final int PART_ROW_COUNT = 65_536;
    // a specification: the columns of the PARTITION BY, each with its type; the kept columns; the orders; the calls; and the place of the
    // designated timestamp in the list of kept columns, or -1
    public static final int SPEC_CALLS_OFFSET = 48;
    public static final int SPEC_CALL_COUNT_OFFSET = 56;
    public static final int SPEC_KEPT_COUNT_OFFSET = 24;
    public static final int SPEC_KEPT_OFFSET = 16;
    public static final int SPEC_KEYS_OFFSET = 0;
    public static final int SPEC_KEY_COUNT_OFFSET = 8;
    public static final int SPEC_ORDERS_OFFSET = 32;
    public static final int SPEC_ORDER_COUNT_OFFSET = 40;
    public static final int SPEC_SIZE = 72;
    public static final int SPEC_TIME_OFFSET = 64;
    private static final MethodHandle AWAIT_TURN = NativeCalls.bind("qdb_stream_window_await_turn", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle BEGIN_PART = NativeCalls.bind("qdb_window_reader_begin", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle BEGIN_STREAM = NativeCalls.bind("qdb_stream_window_begin", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle CREATE = NativeCalls.bind("qdb_window_create", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_DRIVER = NativeCalls.bind("qdb_window_create_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_READER = NativeCalls.bind("qdb_window_create_reader", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_SPEC = NativeCalls.bind("qdb_window_create_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_STREAM = NativeCalls.bind("qdb_stream_window_create", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle DESTROY = NativeCalls.bind("qdb_window_destroy", null, JAVA_LONG);
    private static final MethodHandle DESTROY_DRIVER = NativeCalls.bind("qdb_window_destroy_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_READER = NativeCalls.bind("qdb_window_destroy_reader", null, JAVA_LONG);
    private static final MethodHandle DESTROY_SPEC = NativeCalls.bind("qdb_window_destroy_spec", null, JAVA_LONG);
    private static final MethodHandle DESTROY_STREAM = NativeCalls.bind("qdb_stream_window_destroy", null, JAVA_LONG);
    private static final MethodHandle END_STREAM = NativeCalls.bind("qdb_stream_window_end", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle FAILURE = NativeCalls.bindGetter("qdb_window_failure", JAVA_LONG);
    private static final MethodHandle FAMILY = NativeCalls.bindGetter("qdb_window_family", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH = NativeCalls.bind("qdb_window_finish", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FREE_PART = NativeCalls.bind("qdb_window_free_part", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FREE_PART_COUNT = NativeCalls.bindGetter("qdb_window_free_parts", JAVA_LONG);
    private static final MethodHandle HAS_TURN = NativeCalls.bindGetter("qdb_stream_window_has_turn", JAVA_LONG, JAVA_INT);
    private static final MethodHandle IS_STREAM = NativeCalls.bindGetter("qdb_window_is_stream", JAVA_LONG);
    private static final MethodHandle IS_STREAM_DONE = NativeCalls.bindGetter("qdb_stream_window_is_done", JAVA_LONG, JAVA_INT);
    private static final MethodHandle IS_STREAM_SPLIT = NativeCalls.bindGetter("qdb_stream_window_is_split", JAVA_LONG);
    private static final MethodHandle KEEP_STREAM = NativeCalls.bind("qdb_stream_window_keep", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle KEPT_STREAM_BYTES = NativeCalls.bindGetter("qdb_stream_window_kept_size", JAVA_LONG, JAVA_INT);
    private static final MethodHandle NEXT_ROUND = NativeCalls.bind("qdb_window_next_round", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle NEXT_ROWS = NativeCalls.bind("qdb_window_reader_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_STREAM = NativeCalls.bind("qdb_stream_window_next", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle PART_BYTES = NativeCalls.bindGetter("qdb_window_part_bytes", JAVA_LONG);
    private static final MethodHandle PART_COUNT = NativeCalls.bindGetter("qdb_window_parts", JAVA_LONG);
    private static final MethodHandle PUSH = NativeCalls.bind("qdb_window_push", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH_STREAM = NativeCalls.bind("qdb_stream_window_push", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle READER_LASTING = NativeCalls.bindGetter("qdb_window_reader_lasting", JAVA_LONG);
    private static final MethodHandle RENEW_STREAM = NativeCalls.bind("qdb_stream_window_renew", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RUN = NativeCalls.bind("qdb_window_run", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RUN_STREAM = NativeCalls.bind("qdb_stream_window_run", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle TEXT_BYTES = NativeCalls.bindGetter("qdb_window_text_bytes", JAVA_LONG);

    private NativeWindow() {
    }

    /**
     * Whether the morsel that {@code driver} reads has the turn. If not, a call of {@link #runStream} will name the driver
     * once it has.
     */
    public static boolean awaitTurn(long stream, int driver) {
        try {
            return NativeCalls.check((long) AWAIT_TURN.invokeExact(stream, driver)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Starts to read part {@code part} of the result.
     */
    public static void beginPart(long reader, long execution, long part) {
        try {
            NativeCalls.check((long) BEGIN_PART.invokeExact(reader, execution, part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Driver {@code driver} begins to read morsel {@code morsel} of a stream. The drivers begin each number once, from 0 on
     * without a gap, each after it took the results of its last morsel.
     * <p>
     * The morsels have the <i>turn</i> one after another, and {@link #hasTurn} tells whether this one has it: its driver
     * {@link #pushStream pushes} its batches and has their results at once. The others {@link #keepStream keep} their
     * batches, and {@link #endStream end} their morsels without a wait: whoever has the turn computes the results of the
     * morsels behind its own, see {@link #runStream}.
     */
    public static void beginStream(long stream, int driver, long morsel) {
        try {
            NativeCalls.check((long) BEGIN_STREAM.invokeExact(stream, driver, morsel));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * An execution. {@code expectedRows}: the rows of the input, a hint, or 0.
     * {@code priorBits}: the high bits of the hash of the PARTITION BY that all rows share, as an exchange spread them by these.
     */
    public static long create(long spec, long allocator, long expectedRows, int priorBits) {
        try {
            return NativeCalls.check((long) CREATE.invokeExact(spec, allocator, expectedRows, priorBits));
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

    /**
     * A reader of the columns whose numbers the {@code outputCount} ints at {@code outputs} list: those of the kept
     * columns, which the results of the calls follow.
     */
    public static long createReader(long spec, long allocator, long outputs, int outputCount) {
        try {
            return NativeCalls.check((long) CREATE_READER.invokeExact(spec, allocator, outputs, outputCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A specification from its {@link #SPEC_SIZE}-byte description at {@code description}.
     */
    public static long createSpec(long description, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_SPEC.invokeExact(description, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A stream that {@code drivers} threads run, whose numbers count up from 0. The one that has the turn computes the
     * results, until the others rest for long. Then the rows of different partitions have turns of their own.
     * {@code isSplit}: they do so soon, for tests.
     */
    public static long createStream(long spec, long allocator, int drivers, boolean isSplit) {
        try {
            return NativeCalls.check((long) CREATE_STREAM.invokeExact(spec, allocator, drivers, isSplit ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroy(long execution) {
        try {
            DESTROY.invokeExact(execution);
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

    public static void destroyStream(long stream) {
        try {
            DESTROY_STREAM.invokeExact(stream);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Driver {@code driver} read its morsel to the end, and calls {@link #runStream} next.
     */
    public static void endStream(long stream, int driver) {
        try {
            NativeCalls.check((long) END_STREAM.invokeExact(stream, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error of the cell for which {@link #push} returned {@link NativeRowBatch#PROGRESS_FAILED}, valid until the
     * driver's next call.
     */
    public static long failure(long driver) {
        try {
            return NativeCalls.check((long) FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The code of the function named {@code size} bytes at {@code name}, a name of {@code WindowLowering.Family}, or -1 when
     * there is none.
     */
    public static int familyOf(long name, long size) {
        try {
            return (int) NativeCalls.check((long) FAMILY.invokeExact(name, size));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input of a driver.
     */
    public static void finish(long execution, long driver) {
        try {
            NativeCalls.check((long) FINISH.invokeExact(execution, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Frees bulk part {@code part} of a completed window execution once all readers stop.
     */
    public static void freePart(long execution, long part) {
        try {
            NativeCalls.check((long) FREE_PART.invokeExact(execution, part));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Number of independently freeable bulk parts in a completed execution, or 0 before completion.
     */
    public static long freePartCount(long execution) {
        try {
            return NativeCalls.check((long) FREE_PART_COUNT.invokeExact(execution));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether the morsel that {@code driver} reads has the turn, and so keeps it to its end.
     */
    public static boolean hasTurn(long stream, int driver) {
        try {
            return NativeCalls.check((long) HAS_TURN.invokeExact(stream, driver)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether a stream can compute the calls.
     */
    public static boolean isStream(long spec) {
        try {
            return NativeCalls.check((long) IS_STREAM.invokeExact(spec)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether the results of the morsel that {@code driver} ended are there, which {@link #nextStream} takes.
     */
    public static boolean isStreamDone(long stream, int driver) {
        try {
            return NativeCalls.check((long) IS_STREAM_DONE.invokeExact(stream, driver)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether the drivers of a stream computed the rows of different partitions side by side, see {@link #createStream}.
     */
    public static boolean isStreamSplit(long stream) {
        try {
            return NativeCalls.check((long) IS_STREAM_SPLIT.invokeExact(stream)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Keeps the rows of {@code input} for {@code driver}, whose results will be in {@code batch}, as those of
     * {@link #pushStream} are: {@link #nextStream} ends it once they are there. Until then the memory of the input stays as
     * it is. Returns {@link NativeRowBatch#PROGRESS_NEEDS_INPUT}, or {@link NativeRowBatch#PROGRESS_HAS_OUTPUT} when a cell
     * of them ends the morsel, and the driver leaves out the rest of it.
     */
    public static int keepStream(long stream, int driver, long input, long batch) {
        try {
            return (int) NativeCalls.check((long) KEEP_STREAM.invokeExact(stream, driver, input, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes that a stream has for the batches of {@code driver}: those of its morsel, and the most of an earlier one.
     */
    public static long keptStreamBytes(long stream, int driver) {
        try {
            return NativeCalls.check((long) KEPT_STREAM_BYTES.invokeExact(stream, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes the stream of a single driver as new for another execution, with the memory that it has, and returns whether it
     * did. Otherwise it is of no more use, and the caller destroys it.
     */
    public static boolean renewStream(long stream) {
        try {
            return NativeCalls.check((long) RENEW_STREAM.invokeExact(stream)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Plans the next round of an execution, whose drivers all finished, and returns the number of its calls, or 0 after
     * the last. {@code dictionaries}: for each of the {@code keptCount} kept columns the address of a description of its
     * dictionary, see {@link NativeExpressions#SYMBOLS_DESC_SIZE}, or 0. These stay until the execution ends.
     */
    public static long nextRound(long execution, long dictionaries, int keptCount) {
        try {
            return NativeCalls.check((long) NEXT_ROUND.invokeExact(execution, dictionaries, keptCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Reads the next rows of the part.
     */
    public static int nextRows(long reader, long execution, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT_ROWS.invokeExact(reader, execution, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Goes on after a {@link #pushStream} that returned {@link NativeRowBatch#PROGRESS_HAS_OUTPUT}, or takes the first rows
     * that {@code driver} kept and did not take, whose {@code batch} it is, and returns what that call does. The morsel is
     * {@link #isStreamDone done}, or has the turn and {@link #runStream} ran.
     */
    public static int nextStream(long stream, int driver, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT_STREAM.invokeExact(stream, driver, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Total bulk native bytes held across all freeable parts of a completed execution.
     */
    public static long partBytes(long execution) {
        try {
            return NativeCalls.check((long) PART_BYTES.invokeExact(execution));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number of parts of the result, once the last round ended.
     */
    public static long partCount(long execution) {
        try {
            return NativeCalls.check((long) PART_COUNT.invokeExact(execution));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Keeps the rows that the {@link #INPUT_SIZE} bytes at {@code input} describe, at most as many as a batch has. Returns
     * {@link NativeRowBatch#PROGRESS_NEEDS_INPUT}, or {@link NativeRowBatch#PROGRESS_FAILED} for a cell that a call, a key or an order reads, see
     * {@link #failure}.
     */
    public static int push(long execution, long driver, long input) {
        try {
            return (int) NativeCalls.check((long) PUSH.invokeExact(execution, driver, input));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Writes the rows that {@code input} describes, as for {@link #push}, with their results to {@code batch}, which reads
     * the memory of the input. A cell that a call or a key reads and that failed, or a result that did, ends the input: the
     * batch has the rows before it, and {@link NativeRowBatch#PROGRESS_HAS_OUTPUT} asks for a call of {@link #nextStream}, or there are
     * none, and {@link NativeRowBatch#PROGRESS_FAILED} tells that the batch has the error. The morsel of {@code driver} has
     * the turn, see {@link #beginStream}, and the driver took the results of all batches it kept.
     */
    public static int pushStream(long stream, int driver, long input, long batch) {
        try {
            return (int) NativeCalls.check((long) PUSH_STREAM.invokeExact(stream, driver, input, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of a byte per output column telling whether the last {@link #nextRows} left its values and mapping in
     * storage that lasts as long as the execution.
     */
    public static long readerLasting(long reader) {
        try {
            return NativeCalls.check((long) READER_LASTING.invokeExact(reader));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Runs call {@code call} of the round, in the memory of {@code driver}.
     */
    public static void run(long execution, long driver, long call) {
        try {
            NativeCalls.check((long) RUN.invokeExact(execution, driver, call));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Computes what {@code driver} can: the results of the batches it kept while its morsel has the turn, and after the end
     * of that also those of the next morsels. Returns the number of a driver that waits, and has the turn or its results
     * now, which the caller wakes before it calls again, or -1 at the end.
     */
    public static int runStream(long stream, int driver) {
        try {
            return (int) NativeCalls.check((long) RUN_STREAM.invokeExact(stream, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The bytes that the drivers copied out of batches of the values whose size varies, once the last round ended.
     */
    public static long textBytes(long execution) {
        try {
            return NativeCalls.check((long) TEXT_BYTES.invokeExact(execution));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
