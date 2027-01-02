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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * A blocking kernel of the Rust engine: its drivers keep rows, merge them in rounds of tasks, and then any threads read
 * the parts of the output, see {@link RoundsInput}, which owns the kernel. The kernel exists from {@link #open} to
 * {@link #release}.
 */
interface RoundsKernel extends QuietCloseable {

    /**
     * Whether a driver can end the input of the execution long before its last row, see {@link Driver#push}.
     */
    default boolean canEndInput() {
        return false;
    }

    /**
     * See {@link io.questdb.griffin.batch.PipelineSink#enoughRows()}.
     */
    default long enoughRows() {
        return Long.MAX_VALUE;
    }

    /**
     * Counts the parts of the output, which follow each other, once every round ended.
     */
    int countParts();

    /**
     * The rows of the output.
     */
    RecordMetadata getMetadata();

    /**
     * Whether synthesized rows emitted by this kernel can introduce {@link SymbolTable#VALUE_IS_NULL}
     * into {@code columnIndex}.
     */
    default boolean isNullSynthesizable(int columnIndex) {
        return false;
    }

    /**
     * Whether the rows of the input can change the output of this execution.
     */
    default boolean needsInput() {
        return true;
    }

    Driver newDriver();

    Reader newReader();

    /**
     * Plans the next round, once all tasks of the last one ended, and returns the number of its tasks, or 0 at the end.
     */
    int nextRound();

    /**
     * Makes the kernel for an execution over {@code symbols} (and {@code rows} when a segment feeds it, or null on a
     * single-driver pipeline), which is open.
     */
    void open(SymbolTableSource symbols, long inputSize, @Nullable DriverSegment rows, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Whether a driver takes long batches, see {@link PipelineSink#readsLongBatches}.
     */
    default boolean readsLongBatches() {
        return false;
    }

    /**
     * Ends the execution, after its drivers and readers.
     */
    @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * The rows of the output at most, where the open kernel tells it, or -1.
     */
    default long rowBound() {
        return -1;
    }

    /**
     * Reports the runtime active driver count of the segment reading this kernel's parts, before input collection and
     * rounds run.
     */
    default void setOutputDriverCount(int driverCount) {
    }

    /**
     * Whether the open can suspend at a wait, and then opens again.
     */
    boolean waitsAtOpen();

    /**
     * The rows that one driver keeps, and its memory for the tasks it runs. A close ends an execution.
     */
    interface Driver extends QuietCloseable {
        void finish();

        void merge(int task);

        /**
         * Takes the rows of {@code batch}, whose order tokens count up from {@code firstToken}, the ordinal of their morsel
         * in the high half, and returns the ordinal of the first morsel that can end, with all later ones, as no other row
         * of them changes the output, or {@link Integer#MAX_VALUE}.
         */
        int push(BatchView batch, long firstToken);
    }

    /**
     * Reads parts of the output for one thread. A close ends an execution.
     */
    interface Reader extends QuietCloseable {
        void begin(int part);

        /**
         * Writes the next rows of the part to {@code output}, the dictionaries of whose columns {@code symbols} has, and
         * returns whether there are more. There may be none.
         */
        boolean next(BatchView output, ObjList<SymbolTable> symbols);
    }
}
