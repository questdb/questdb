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

import io.questdb.griffin.batch.scan.RowFetch;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntHashSet;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a scan, or groups, see {@code RetainedGroups}, that one consumer keeps by locator, see
 * {@link RowRetention#retainRows}, and whose columns it publishes later through a {@link RowFetch}. A locator is the {@link Rows} row id of the frame or partition of the
 * row, counted from zero in the scan's own numbering, and of its row there; while a consumer retains its rows, the scan
 * gives each row it serves the row id of the same frame or partition counted from one, see {@link BatchView#getRowId} and
 * {@link #LOCATOR_OFFSET}.
 * <p>
 * A consumer keeps the locator of a row and, where {@link #isLocated} is false for a column, a copy of its value. The
 * rows stay readable through the execution: the scan keeps the snapshot of its table until it is released, after its
 * consumers have emitted.
 * <p>
 * Lifetime: the scan builds the rows, owns them and frees them as it closes. Each execution of the consumer opens
 * them once the scan is open, see {@link #open}, and releases them, see {@link #release}; the scan releases them too
 * as its execution ends, so a release may come twice. The consumer takes a fetch for each thread that publishes as the
 * first execution needs it, see {@link #newFetch(boolean, ExecutionMemory)}, and reuses it across executions.
 */
public interface RetainedRows extends QuietCloseable {
    /**
     * What the locator of a row is above its scan row id, which counts the frames or partitions from one, see
     * {@link TableScan.RowIds#FRAME}.
     */
    long LOCATOR_OFFSET = -Rows.toRowID(1, 0);

    /**
     * What the locator of each row of {@code batch}, whose rows the scan published, is above the value of the row in the
     * column of the ids, see {@link BatchView#getRowIds}, or above its physical row there when the column has no values.
     */
    static long locatorOffset(BatchView batch) {
        return LOCATOR_OFFSET + (batch.getRowIds().getDataAddress() == 0 ? batch.getRowIdBase() : 0);
    }

    /**
     * Frees part {@code task} of the rows, unless the consumer {@link #keep keeps} one of them, see
     * {@link #getFreeTaskCount}.
     */
    default void free(int task) {
        throw new UnsupportedOperationException();
    }

    /**
     * The bytes a consumer's copy of a row of the open execution takes: the values of the columns it copies, the bytes
     * the values of a column of variable size take a row on average, and the entry of a column of variable size it
     * locates; -1 where the rows do not tell.
     */
    default long getCopyRowBytes() {
        return -1;
    }

    /**
     * The columns of the scan that the scan reads first, as a consumer that keeps rows by locator reads no other column
     * of them until it publishes them, or null for every column.
     */
    @Nullable IntHashSet getEarlyColumns();

    /**
     * The number of the tasks that {@link #free} the rows that the consumer does not publish, or 0 when they stay until
     * the execution ends. Rows that take much memory take as long to free as to read, which one thread alone does at the
     * end. A consumer that publishes few of them calls this once it knows which, before it publishes any; then it
     * {@link #keep keeps} each of these, and then any threads run the tasks, each once.
     */
    default int getFreeTaskCount() {
        return 0;
    }

    /**
     * Whether a publish by locator reads published column {@code column} at no more cost than a copy of its value
     * that a consumer would keep: the consumer keeps no copy of a located column, and copies the others. A scan of
     * frames locates every column, unless an index read selects the rows of its Parquet frames, which a publish would
     * decode again, or a sort without a LIMIT publishes several narrow columns of every row. A scan of explicit reads
     * locates its columns of variable size, which a publish reads back by extents; narrow values read back in no order
     * would cost far more than their bytes.
     */
    boolean isLocated(int column);

    /**
     * Whether a row published again reads nothing again: the rows lie in pages that stay mapped while the scan is
     * open. A consumer that publishes a row once for each of its matches keeps a copy of the rows otherwise.
     */
    boolean isRepublishCheap();

    /**
     * Tells the rows that the consumer publishes that with the locator {@code locator}, see {@link #getFreeTaskCount}.
     * Returns whether any part remains unkept and can still be freed.
     */
    default boolean keep(long locator) {
        throw new UnsupportedOperationException();
    }

    /**
     * A fetch for one publishing thread, which the rows own and free as they close. {@code isAppending}: the consumer writes
     * the columns that the rows do not locate to the output itself, before the fetch. {@code memory}: that of the native
     * fetch and its descriptions, which stay for the next execution then, or null. A fetch taken while an execution is open
     * belongs to it.
     */
    RowFetch newFetch(boolean isAppending, @Nullable ExecutionMemory memory);

    /**
     * Binds the consumer's execution once the scan is open.
     */
    void open(SqlExecutionContext executionContext);

    /**
     * Adds what the publishes of the open execution read to {@code sink}.
     */
    void readEvidence(ExchangeEvidence sink);

    /**
     * Releases the consumer's execution: what the fetches hold, the memory they read into included, and returns the
     * failure, which folds onto {@code failure} when it is not null. A second release does nothing.
     */
    @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * Tells the publishes that follow that they return to each other's rows, in no order: the rows may keep what they
     * decoded or read for them, up to {@code maxCachedBytes}.
     */
    void revisit(long maxCachedBytes);
}
