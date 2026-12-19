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

package io.questdb.griffin.batch;

import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntConsumer;

/**
 * The batch implementation of one bound window call: a family over the physical type of its argument, its resolved
 * frame and its constants, which holds no partition state. It evaluates rows two ways, as legacy's function would:
 * <ul>
 *     <li>{@link #stream}: the rows of a batch in the window's order, the partitions interleaved, each with the state
 *     record of its partition, in which the kernel keeps {@link #stateSize()} bytes at its offset;</li>
 *     <li>{@link #evaluate}: one partition of the rows a materialized window retains, in the window's order, with
 *     random access to every row of the partition;</li>
 *     <li>{@link #reduce}: every partition of the rows a materialized window retains at once, for a frame that holds
 *     the whole partition: one pass in the window's order reduces each partition to {@link #reductionSize()} bytes,
 *     and one pass in row order writes each row's result from its partition's reduction.</li>
 * </ul>
 * Each loop reads its argument as dense fixed-width values and writes fixed-width results, with no virtual call per
 * row. A kernel that streams no frame of its family is evaluated only, as legacy evaluates its function in passes. An
 * execution opens a kernel and releases it, as often as it starts its rows again, and closes it once.
 */
interface WindowKernel extends QuietCloseable {
    /**
     * Frees what the kernel owns, the parameters it reads included; nothing for a kernel that owns nothing.
     */
    @Override
    default void close() {
    }

    /**
     * Writes the state of a partition that no row reached at {@code state}.
     */
    void initialize(long state);

    /**
     * Whether the window's order traverses its sort backward for this call: the order of the call's window with the
     * rows of equal keys in reverse input order, as legacy's function scans the rows of its sorted window backward.
     */
    boolean isBackward();

    /**
     * Opens the kernel for its execution: reads the parameters that a bind variable may set, as legacy reads them as
     * it opens, and lets the execution's tracker charge the memory the kernel keeps between its runs; nothing for a
     * kernel without either.
     */
    default void open(SqlExecutionContext executionContext) throws SqlException {
    }

    /**
     * Whether {@link #evaluate} reads the starts of the peer groups of its runs, see {@link Run#peers}.
     */
    boolean readsPeers();

    /**
     * Whether the kernel reads the designated timestamps of the rows: a RANGE frame that counts time back from the
     * current row, or an alpha that decays over time.
     */
    default boolean readsTimestamps() {
        return false;
    }

    /**
     * The bytes of a partition's reduction, 8-byte aligned, for a kernel that evaluates a materialized window through
     * {@link #reduce}, 0 for one that evaluates it run by run through {@link #evaluate}.
     */
    default int reductionSize() {
        return 0;
    }

    /**
     * The bytes the kernel's evaluation keeps per row of the evaluated rows, at {@link Run#scratch} or
     * {@link Reduction#scratch}, 0 when it keeps none.
     */
    default int scratchSize() {
        return 0;
    }

    /**
     * The bytes of a partition's streaming state, 8-byte aligned, 0 when the kernel keeps none; for a kernel that
     * evaluates runs, the bytes of {@link Run#state}.
     */
    int stateSize();

    /**
     * Whether a materialized window evaluates the kernel by streaming its rows in the window's order through
     * {@link #stream}, each partition with a state record of its own, as legacy evaluates its function of one pass
     * over the rows of its sorted window, rather than through {@link #evaluate} or {@link #reduce}.
     */
    default boolean streamsSorted() {
        return false;
    }

    /**
     * Evaluates the rows of {@code run} into their results.
     */
    void evaluate(Run run);

    /**
     * Raises the error of the row at which {@link #stream} stopped short of its batch's rows.
     */
    default void raise() {
        throw new AssertionError("the kernel streams every row");
    }

    /**
     * Frees the memory the kernel kept between its runs, which {@link #open} takes again.
     */
    default void release() {
    }

    /**
     * Evaluates the rows of {@code reduction} into their results: reduces each partition into its reduction, then
     * writes each row's result.
     */
    default void reduce(Reduction reduction) {
        throw new AssertionError("the kernel evaluates runs");
    }

    /**
     * Updates the partitions of the rows {@code [0, batch.count)} of a batch and writes their results at
     * {@code output}, one value per row, and returns the rows it completed: {@code batch.count}, or the first row
     * whose result fails, whose error {@link #raise} raises. {@link #evaluate} and {@link #reduce} raise the error of
     * a failing result as they meet it.
     */
    int stream(Batch batch, long output);

    /**
     * The rows of a batch that {@link #stream} reads: for each, the address of its partition's state record, the
     * argument values of the call, and the designated timestamps where its frame counts time.
     */
    final class Batch {
        int count;
        // An ordered one-row offset has already written the missing row's default to its result.
        boolean defaultPrepared;
        WindowRowValue rowValue;
        // the arena of the partitions' rings
        GroupByAllocator heap;
        BatchView input;
        // First input row in this run when a live-view checkpoint splits a prepared batch.
        int inputLo;
        // A materialized window maps the sorted rows of this batch to their positions in the retained input.
        long inputOrdinals;
        // The materialized input and the position of this run in its sorted row IDs when a rank compares retained peers.
        @Nullable WindowEvaluator retained;
        int retainedLo;
        long retainedOrdinals;
        // the call's state in a partition record
        int offset;
        // the call's second argument value of each row, or 0
        long secondValues;
        // the address of each row's partition record, a long each
        long states;
        // the designated timestamp of each row, a long each, or 0
        long timestamps;
        // the call's argument value of each row, or 0
        long values;

        int inputRow(int index) {
            return inputOrdinals == 0 ? inputLo + index : Unsafe.getInt(inputOrdinals + ((long) index << 2));
        }
    }

    /**
     * A partition of the retained rows in the window's order: positions {@code [lo, hi)} of {@link #ordinals}, the
     * retained row of each position, an int each. Values, timestamps and results are by retained row; an array result
     * goes to the result columns through {@link #putArray}.
     */
    final class Run {
        private final WindowEvaluator.Results resultColumns;
        SqlExecutionCircuitBreaker circuitBreaker;
        // Reloads an observable operand at its original row when a shorter following frame visits it again.
        @Nullable IntConsumer readFollowingInput;
        // the call's column among the result columns
        int column;
        // Completed operand reads in a suspended bounded-following FIRST_VALUE partition.
        int followingValueOffset;
        WindowRowValue rowValue;
        int hi;
        int lo;
        long ordinals;
        // an int per position, 1 where a peer group of the run starts
        long peers;
        // the result columns of the window
        long results;
        // the kernel's own bytes, scratchSize() per row of the evaluation
        long scratch;
        long secondValues;
        // stateSize() bytes of the kernel's own
        long state;
        long timestamps;
        long values;

        Run(WindowEvaluator.Results resultColumns) {
            this.resultColumns = resultColumns;
        }

        /**
         * Writes {@code value} as the array result of retained row {@code row}.
         */
        void putArray(int row, ArrayView value) {
            resultColumns.putArray(row, column, value);
        }
    }

    /**
     * The rows a materialized window retains, all its partitions: {@link #count} rows, each in {@link #sequence} in the
     * window's order and in {@link #rows} in row order, and the partition of each. Values and results are by retained
     * row.
     */
    final class Reduction {
        int count;
        // the partition of each retained row, an int each, 0 for the one partition of a window without PARTITION BY
        long ids;
        int partitionCount;
        // the reductions of the partitions, reductionSize() bytes each
        long reductions;
        // the retained row of each position in row order, an int each, 0 when the positions are the rows
        long rows;
        // the kernel's own bytes, scratchSize() per row
        long scratch;
        // the retained row of each position in the window's order, an int each, 0 when the positions are the rows
        long sequence;
        long results;
        long secondValues;
        long values;

        /**
         * The address of the reduction of the partition of retained row {@code row}, of {@code size} bytes.
         */
        long reductionOf(int row, int size) {
            return ids == 0 ? reductions : reductions + (long) Unsafe.getInt(ids + ((long) row << 2)) * size;
        }

        /**
         * The retained row at position {@code position} in row order.
         */
        int rowAt(int position) {
            return rows == 0 ? position : Unsafe.getInt(rows + ((long) position << 2));
        }

        /**
         * The retained row at position {@code position} in the window's order.
         */
        int sequenceAt(int position) {
            return sequence == 0 ? position : Unsafe.getInt(sequence + ((long) position << 2));
        }
    }
}
