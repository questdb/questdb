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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import org.jetbrains.annotations.Nullable;

/**
 * The batch implementation of an aggregate call: one bound call of a family over the physical types of its arguments,
 * which holds no group state. A group's state is {@link #stateSize()} bytes at an address its store owns, laid out as
 * the legacy function lays out its map value. A kernel reads its arguments as the dense values of a batch in
 * {@link #argumentType(int)} and updates, merges and finishes groups in one monomorphic loop each: {@code states},
 * {@code destinations} and {@code sources} list the address of one group's states per row or group, a long each, and
 * {@code offset} places the kernel's state among them.
 * <p>
 * The transitions are legacy's, so a state holds the bytes the legacy function's map value holds after the same rows:
 * {@link #first} is the function's {@code computeFirst}, applied at the row that creates a group, {@link #next} and
 * {@link #reduce} are its {@code computeNext}, {@link #merge} its {@code merge}, and {@link #empty} its
 * {@code setEmpty}, the state of a group that no row reached. A sum of integers is the exception: legacy's function
 * keeps the sum alone and takes a partial sum that passes through {@code Long.MIN_VALUE} for NULL, while the kernel
 * keeps a flag next to it, and so returns the sum of the rows whatever their order and their split.
 * <p>
 * A kernel of a family whose state grows with the values of a group, such as a set of distinct values, keeps the fixed
 * part in its state and the rest in the {@link StateHeap} of its aggregation, which it binds as it is built; such a
 * kernel belongs to one aggregation and lays its state out as it needs, see {@link #mapValueSize}.
 * <p>
 * The {@code values} a kernel that reads one input per row takes are the dense values of its only argument. A kernel
 * that reads more, several arguments or the order token of each row, see {@link #readsOrder()}, takes the address of
 * its input table instead: a long per input, the address of the dense values of each argument in call order, then that
 * of the rows' tokens. A row's token orders it against every row of every state of the aggregation, so a kernel that
 * keeps the values of its rows by their places, such as {@code first()}, merges the partial states of any split of the
 * rows to the state of all of them. A kernel that reads no argument takes the address of the ordinal of the grouping
 * set whose groups it updates, an INT, which is 0 in an aggregation without grouping sets.
 * <p>
 * A STRING or VARCHAR argument reaches the kernel as text entries, whose header holds the size legacy's getter of the
 * size reads, see {@link AggregateArguments}, and an array argument as array entries.
 */
public interface AggregateKernel {
    /**
     * Adds {@code rows} rows to the state at {@code state} without reading them: only a kernel that reads no argument,
     * see {@link #argumentType()}, counts rows this way.
     */
    void addRows(long state, long rows);

    /**
     * Writes the values of the {@code count} rows that {@link #demand} listed at {@code rows}, an int each, into the
     * states of their groups, which {@code states} lists by row: the values of the first argument, dense at
     * {@code values} in the order of the list.
     */
    default void apply(long states, long offset, long values, long rows, int count) {
        throw new UnsupportedOperationException();
    }

    /**
     * The arguments of the call the kernel reads per row: none, or the first {@code n} in call order.
     */
    default int argumentCount() {
        return argumentType() == ColumnType.UNDEFINED ? 0 : 1;
    }

    /**
     * The physical type of the values the kernel reads, of its first argument, or {@link ColumnType#UNDEFINED} when it
     * reads none.
     */
    int argumentType();

    /**
     * The physical type of the values of argument {@code index}, of the first {@link #argumentCount()}.
     */
    default int argumentType(int index) {
        assert index == 0;
        return argumentType();
    }

    /**
     * The distinct values the kernel added to the sets of its groups so far, which legacy's sharding trigger counts with
     * the groups, see {@link BatchGroupMerge#isOverShardingThreshold}; 0 for a family without such sets.
     */
    default long cardinality() {
        return 0;
    }

    /**
     * Forgets the buffers the kernel keeps in the heap of its aggregation apart from the states of the groups, as the
     * aggregation frees every block of the heap at once: as an execution opens, and as a SAMPLE BY drops the groups of a
     * bucket and a WINDOW JOIN ends a window, see {@link StateHeap#clear()}.
     */
    default void clearHeap() {
    }

    /**
     * Updates the groups of the rows {@code [0, count)} but for the value of the first argument, which it does not read,
     * and lists the rows whose update reads it, in row order, at {@code rows}, an int each, and returns their number:
     * the demand pass of a kernel whose state decides alone, from the rows' tokens and the values of its other
     * arguments, which rows' value it reads, see {@link #hasDemandPass()}. {@code states} lists the states of each
     * row's group, of which the {@code firstCount} rows at {@code firstRows} start their groups. {@link #apply} then
     * writes the values of the listed rows, so the value is computed for those rows alone.
     */
    default int demand(long states, long offset, long values, long firstRows, int firstCount, int count, long rows) {
        throw new UnsupportedOperationException();
    }

    /**
     * Writes the state of a group that no row reached at {@code state}.
     */
    void empty(long state);

    /**
     * Writes the result of each of {@code count} groups, whose states {@code states} lists, at {@code output} in
     * {@link #resultType()}.
     */
    void finish(long states, long offset, int count, long output);

    /**
     * Appends the result of each of {@code count} groups, whose states {@code states} lists, to {@code output}, a
     * buffer of the call's type that holds no row yet: a fixed-width result through
     * {@link #finish(long, long, int, long)}, a variable-size one value by value. A result that fails, a DECIMAL past
     * its precision, becomes the error of its cell, which a reader of the cell raises, as legacy raises it where a
     * consumer reads the value.
     */
    default void finish(long states, long offset, int count, ColumnBuffer output) {
        finish(states, offset, count, output.appendFixedRows(count));
    }

    /**
     * Starts the group of each of the {@code count} rows listed at {@code rows}, an int each, with the row's value: the
     * row created its group, whose states {@code states} lists at the row.
     */
    void first(long states, long offset, long values, long rows, int count);

    /**
     * Whether the kernel's state decides alone which rows' value of the first argument its updates read, see
     * {@link #demand}.
     */
    default boolean hasDemandPass() {
        return false;
    }

    /**
     * Interpolates the states at {@code left} and {@code right}, of two buckets of a FILL(LINEAR) with a gap between,
     * at the boundary {@code boundary} of the gap: the state at {@code left} takes the part of the path between the
     * two up to the boundary when {@code isEnd}, else the state at {@code right} takes the part from the boundary on,
     * as legacy's {@code interpolateBoundary()} does. Only a family that interpolates its state rather than its result,
     * see {@link BatchAggregateCompiler#interpolation}, implements it.
     */
    default void interpolateBoundary(long left, long right, long boundary, boolean isEnd) {
        throw new UnsupportedOperationException();
    }

    /**
     * Writes into the state at {@code result}, which holds the state of a group no row reached, the state of a bucket of
     * width {@code width} in the gap between the states at {@code left} and {@code right}, as legacy's
     * {@code interpolateGap()} does; see {@link #interpolateBoundary}.
     */
    default void interpolateGap(long result, long left, long right, long width) {
        throw new UnsupportedOperationException();
    }

    /**
     * Whether the update of a group by row {@code row} reads the row's value of the first argument: the update of the
     * group whose state is at {@code state}, or, when {@code state} is 0, of the group the row starts. A kernel that
     * reads its first argument at every row answers true; one that reads it at some rows decides as its update does,
     * from the state and the row's other inputs alone, so a value it does not read can be left uncomputed, and a value
     * that fails there fails nothing, as legacy's function never reads it.
     */
    default boolean isDemanded(long state, long values, int row) {
        return true;
    }

    /**
     * Whether {@link #reduce} runs a recurrence of floating arithmetic per row, such as Welford's update, whose latency
     * rather than its throughput bounds the loop: an aggregation reduces such kernels in turn over small blocks of rows,
     * so that the recurrences of its aggregates overlap.
     */
    default boolean isRecurrent() {
        return false;
    }

    /**
     * Whether {@link #first} writes the empty state, as {@link #empty} does, and {@link #next} and {@link #reduce} add
     * the row that created a group as any other: a kernel whose update allocates heap state starts its groups so, as a
     * row that a store adds to scratch states would allocate state that no group holds.
     */
    default boolean isStartedEmpty() {
        return false;
    }

    /**
     * Whether adding a row to a group can fail, as a DECIMAL256 sum past 256 bits fails the query at the row. The store
     * gives such a kernel's {@link #next} no row that started its group in the batch, whose value {@link #first} took:
     * the scratch states that take those rows from the other kernels would add them all up and could fail.
     */
    default boolean isUpdateFallible() {
        return false;
    }

    /**
     * The width of the legacy function's map value, by which the map of the groups picks the implementation legacy's
     * map has, so that the groups come out in legacy's order: the state's own bytes unless the kernel keeps more, such
     * as a token, or lays its state out otherwise, see {@link #stateSize()}.
     */
    default int mapValueSize() {
        return stateSize();
    }

    /**
     * Merges the state of each of {@code count} groups that {@code sources} lists into the state of the same group that
     * {@code destinations} lists.
     */
    void merge(long destinations, long sources, long offset, int count);

    /**
     * Adds the rows {@code [0, count)}, each to the states {@code states} lists at the row.
     */
    void next(long states, long offset, long values, int count);

    /**
     * Opens the kernel for an execution whose SYMBOL argument's keys {@code symbols} resolves, null for an argument of
     * another type: a kernel that reads the text of the keys resolves them with it, and one that reads a constant
     * argument whose value each execution gives, such as a bind variable, reads it from {@code context}. A kernel that
     * holds such an argument frees it as it closes, see {@link java.io.Closeable}.
     */
    default void open(@Nullable SymbolTable symbols, SqlExecutionContext context) throws SqlException {
    }

    /**
     * Whether the kernel reads the order token of each row, see the input table.
     */
    default boolean readsOrder() {
        return false;
    }

    /**
     * Adds the rows {@code [lo, hi)} to the state at {@code state}.
     */
    void reduce(long state, long values, int lo, int hi);

    /**
     * The physical type of the result.
     */
    int resultType();

    /**
     * The bytes of a group's state, which can be more than those of the legacy function's map value, see
     * {@link #mapValueSize()}.
     */
    int stateSize();
}
