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

import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntHashSet;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a scan that one consumer keeps by locator, see {@link RowRetention#retainRows}, and whose columns it
 * publishes later through a {@link RowFetch}. A locator is the {@link Rows} row id of the frame or partition of the
 * row, counted from zero in the scan's own numbering, and of its row there, see {@link #locator(long)}; while a
 * consumer retains its rows, the scan gives each row it serves the row id of the same frame or partition counted
 * from one, see {@link BatchView#getRowId}.
 * <p>
 * A consumer keeps the locator of a row and, where {@link #isLocated} is false for a column, a copy of its value. The
 * rows stay readable through the execution: the scan keeps the snapshot of its table until it is released, after its
 * consumers have emitted.
 * <p>
 * Lifetime: the scan builds the rows, owns them and frees them as it closes. Each execution of the consumer opens
 * them once the scan is open, see {@link #open}, and releases them, see {@link #release}; the scan releases them too
 * as its execution ends, so a release may come twice. The consumer takes its fetches once, see {@link #newFetch()},
 * and reuses them across executions.
 */
interface RetainedRows extends QuietCloseable {

    /**
     * The locator of row {@code row} of {@code batch}, a row the scan published, from the row id the scan gave it.
     */
    static long locator(BatchView batch, int row) {
        assert batch.deferredProjection == null;
        return locator(batch.getRowId(row));
    }

    /**
     * The locator of the row whose scan row id is {@code rowId}: a scan counts its frames or partitions from one in the
     * row ids it gives its rows, see {@link TableScan.RowIds#FRAME}.
     */
    static long locator(long rowId) {
        return Rows.toRowID(Rows.toPartitionIndex(rowId) - 1, Rows.toLocalRowID(rowId));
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
     * Whether a publish by locator reads published column {@code column} at no more cost than a copy of its value
     * that a consumer would keep: the consumer keeps no copy of a located column, and copies the others. A scan of
     * frames locates every column, unless an index read selects the rows of its Parquet frames, which a publish would
     * decode again. A scan of explicit reads locates its columns of variable size, which a publish reads back by
     * extents; narrow values read back in no order would cost far more than their bytes.
     */
    boolean isLocated(int column);

    /**
     * Whether a row published again reads nothing again: the rows lie in pages that stay mapped while the scan is
     * open. A consumer that publishes a row once for each of its matches keeps a copy of the rows otherwise.
     */
    boolean isRepublishCheap();

    /**
     * A fetch for one publishing thread, which the rows own and free as they close.
     */
    RowFetch newFetch();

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
