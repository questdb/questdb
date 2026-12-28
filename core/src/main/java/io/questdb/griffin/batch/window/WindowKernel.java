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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.QuietCloseable;

/**
 * The implementation of one call of a live view's window for batches of rows: a family over the physical type of its
 * argument, its resolved frame and its constants, which holds no partition state. It evaluates the rows of a batch in the
 * window's order, the partitions interleaved, each with the state record of its partition, of {@link #stateSize()} bytes,
 * as legacy's function would. Each loop reads its argument as dense fixed-width values and writes fixed-width results,
 * with no virtual call per row. An execution opens a kernel and releases it, as often as it starts its rows again, and
 * closes it once.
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
     * Opens the kernel for its execution: reads the parameters that a bind variable may set, as legacy reads them as
     * it opens, and lets the execution's tracker charge the memory the kernel keeps between its runs; nothing for a
     * kernel without either.
     */
    default void open(SqlExecutionContext executionContext) throws SqlException {
    }

    /**
     * Whether the kernel reads the designated timestamps of the rows: a RANGE frame that counts time back from the
     * current row, or an alpha that decays over time.
     */
    default boolean readsTimestamps() {
        return false;
    }

    /**
     * The bytes of a partition's state, 8-byte aligned, 0 when the kernel keeps none.
     */
    int stateSize();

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
     * Updates the partitions of the rows {@code [0, batch.count)} of a batch and writes their results at
     * {@code output}, one value per row, and returns the rows it completed: {@code batch.count}, or the first row
     * whose result fails, whose error {@link #raise} raises.
     */
    int stream(Batch batch, long output);

    /**
     * The rows of a batch that {@link #stream} reads: for each, the address of its partition's state record, the
     * argument values of the call, and the designated timestamps where its frame counts time.
     */
    final class Batch {
        int count;
        // the arena of the partitions' rings
        GroupByAllocator heap;
        BatchView input;
        // First input row in this run when a live-view checkpoint splits a prepared batch.
        int inputLo;
        WindowRowValue rowValue;
        // the call's second argument value of each row, or 0
        long secondValues;
        // the address of each row's partition record, a long each
        long states;
        // the designated timestamp of each row, a long each, or 0
        long timestamps;
        // the call's argument value of each row, or 0
        long values;
    }
}
