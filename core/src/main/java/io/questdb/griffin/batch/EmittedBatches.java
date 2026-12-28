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
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the batches an operator emits from the rows it keeps, so that a batch takes at most its share of the
 * query's memory limit: the share of a batch of the query's drivers, or an eighth of the limit where no driver writes
 * batches, see {@link QueryBudget#getBatchByteLimit}. A batch takes the bytes of the values its output holds and the
 * memory the read-back that published them keeps for the batches after it, see {@link RowFetch#getHeldBytes}; the next
 * batch takes the rows that fit the share at the bytes a row of the last one took, or an eighth of the memory that is
 * left where that is less, as the consumer holds some batches while the operator, which works in memory as well, writes
 * the next. Without a limit, or without a tracker, every batch takes the plan's batch row count.
 */
public final class EmittedBatches {
    // the rows of the batch at hand, or 0 before it began
    private int batchRows;
    private long peakBytes;
    // the bytes of a row, 0 while nothing tells
    private long rowBytes;
    private int rows = BatchRuntime.BATCH_ROW_COUNT;
    // charges the memory of the open execution, or null
    private @Nullable MemoryTracker tracker;

    /**
     * The most bytes a batch of the execution took, with the memory its read-back kept.
     */
    public long getPeakBytes() {
        return peakBytes;
    }

    /**
     * Caps the batch size to {@code maxRows} after an out-of-memory retry with a smaller slice.
     */
    public void capRows(int maxRows) {
        final int capped = Math.max(1, maxRows);
        rows = Math.min(rows, capped);
        batchRows = capped;
    }

    /**
     * The rows of the next batch, the same ones until {@link #measure} records it: an operator whose read-back waits comes
     * back for the batch it began, whatever memory the reads took since.
     */
    public int getRows() {
        if (batchRows == 0) {
            batchRows = tracker == null ? rows
                    : Math.min(rows, DriverSegment.batchRows(Math.max(tracker.getAvailableBytes(), 0) / 8, rowBytes));
        }
        return batchRows;
    }

    /**
     * Records the batch of {@code rowCount} rows the operator emitted last, whose values took {@code valueBytes}. The next
     * batch takes the rows that fit the share at the bytes a row of it took, with what {@code fetch}, which read its values
     * or is null, keeps, see {@link RowFetch#getHeldBytes}, and at those of a copy where it told them, see
     * {@link RowFetch#getRowBytes}.
     */
    public void measure(int rowCount, long valueBytes, @Nullable RowFetch fetch) {
        assert rowCount > 0;
        batchRows = 0;
        final long bytes = valueBytes + (fetch != null ? fetch.getHeldBytes() : 0);
        peakBytes = Math.max(peakBytes, bytes);
        final long byteLimit = byteLimit();
        if (byteLimit > 0) {
            rowBytes = Math.max(Numbers.ceilDiv(bytes, rowCount), fetch != null ? fetch.getRowBytes() : 0);
            rows = DriverSegment.batchRows(byteLimit, rowBytes);
        }
    }

    /**
     * Binds an execution whose memory {@code tracker} charges, or none: its first batch takes the rows that fit the share
     * at {@code rowBytes} a row, and what {@code fetch}, which reads their values or is null, takes besides, or, where the
     * operator cannot tell the width of its rows, -1, a few rows, which tell it.
     */
    public void open(@Nullable MemoryTracker tracker, long rowBytes, @Nullable RowFetch fetch) {
        this.tracker = tracker;
        if (rowBytes >= 0 && fetch != null) {
            rowBytes += fetch.getListBytes();
        }
        final long byteLimit = byteLimit();
        batchRows = 0;
        peakBytes = 0;
        this.rowBytes = Math.max(rowBytes, 0);
        rows = byteLimit <= 0 ? BatchRuntime.BATCH_ROW_COUNT : DriverSegment.firstBatchRows(byteLimit, rowBytes);
    }

    /**
     * The bytes a batch may take now, 0 without a memory limit: the drivers that write batches can change as an
     * execution runs.
     */
    private long byteLimit() {
        return tracker != null ? tracker.getBudget().getBatchShare() : 0;
    }
}
