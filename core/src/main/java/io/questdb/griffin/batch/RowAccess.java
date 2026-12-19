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

import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * One reader's access to the rows of a whole input by their ordinal, from 0 on: {@link #position} shows the range of
 * rows that holds a row as a batch, whose row {@code r - getRangeLo()} is row {@code r}. The rows are those the access's
 * {@link Rows} hold, which the accesses of several readers can share: a copy of a pipeline, see {@link CopiedRows}, or
 * the frames of a table, see {@link FrameRows}. A reader positions its own access, which keeps the symbol tables it
 * reads by.
 */
interface RowAccess extends QuietCloseable, SymbolTableSource {
    /**
     * Opens the access for the execution of {@code open}, and its rows when no other access holds them open.
     */
    void beginOpen(BatchOpen open) throws SqlException;

    /**
     * Whether a batch can keep reading the columns of the range shown last after the access shows another, until the
     * rows are released.
     */
    boolean canReference();

    /**
     * Raises the failure of the rows' input after the rows it gave, once {@link #extend()} returned false.
     */
    void checkEnd();

    /**
     * Reads the next block of the rows' input, and returns false once the rows hold all of it, see {@link Rows#extend()}.
     */
    boolean extend();

    /**
     * The row at physical row 0 of the columns of the range shown last: a batch that maps their physical rows maps
     * row {@code r} to physical row {@code r - getPhysicalLo()}.
     */
    long getPhysicalLo();

    /**
     * The row after the last of the range shown last.
     */
    long getRangeHi();

    /**
     * The first row of the range shown last.
     */
    long getRangeLo();

    long getRowCount();

    /**
     * Whether physical row 0 of the columns of the range shown last is NULL in every column, which the NULL-extended
     * rows of an outer join map onto, see {@link BatchPageRows#NULL_ROW}.
     */
    boolean hasNullRow();

    /**
     * Shows the range of rows that holds {@code row}, below {@link #getRowCount()}, and returns it.
     */
    BatchView position(long row);

    @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * The rows that the accesses of one or more readers read. Each access holds the rows, which close once the last
     * holder lets them go, and holds them open in an execution, see {@link SharedOpen}.
     */
    abstract class Rows implements QuietCloseable {
        private final SharedOpen<BatchOpen> opens = new SharedOpen<>(this::openRows, this::releaseRows);
        private int holders;

        /**
         * An access of a reader of its own, which holds the rows until it closes.
         */
        final RowAccess access() {
            final RowAccess access = newAccess();
            holders++;
            return access;
        }

        /**
         * The rows the input holds, or -1 when unknown, as {@link BatchSource#calculateSize()} counts them.
         */
        long calculateSize() {
            return -1;
        }

        /**
         * Raises the failure of the input after the rows it gave, once {@link #extend()} returned false.
         */
        void checkEnd() {
        }

        /**
         * Reads the next block of the input into the rows, and returns false once they hold all of it; rows that hold
         * all of their input when they open return false. The caller checks the circuit breaker between blocks.
         */
        abstract boolean extend();

        abstract long getRowCount();

        /**
         * The rows a filter of the input selects, or null when it has none and every row is visible.
         */
        @Nullable ScanFrameRows.VisibleRows getVisibleRows() {
            return null;
        }

        /**
         * Whether the input failed after the rows it gave, once {@link #extend()} returned false.
         */
        boolean hasFailedEnd() {
            return false;
        }

        /**
         * Holds the rows for a holder other than an access.
         */
        final void hold() {
            holders++;
        }

        /**
         * Whether one reader at a time can read the rows, as reading them moves state they share, see
         * {@link ReplayedRows}.
         */
        boolean isOneReader() {
            return false;
        }

        abstract RowAccess newAccess();

        /**
         * A hold of an access, through which it holds the rows open in each execution.
         */
        final SharedOpen.Hold<BatchOpen> newHold() {
            return opens.newHold();
        }

        /**
         * Opens the rows for the first access of an execution.
         */
        abstract void openRows(BatchOpen open) throws SqlException;

        /**
         * Lets go of what the rows hold for the execution, after its last access or after their open failed partway.
         */
        abstract @Nullable Throwable releaseRows(@Nullable Throwable failure);

        /**
         * The rows the input reports, or -1 when unknown, as {@link BatchSource#reportedSize()} reports them.
         */
        long reportedSize() {
            return -1;
        }

        /**
         * Lets the rows go for a holder, closes them once no holder is left, and returns {@code failure} with a failure
         * of the close folded into it.
         */
        final @Nullable Throwable unhold(@Nullable Throwable failure) {
            assert holders > 0;
            return --holders == 0 ? Misc.freeBestEffort(failure, this) : failure;
        }
    }
}
