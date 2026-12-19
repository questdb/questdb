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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.MemoryTracker;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the batches an operator emits from the rows it keeps, so that a batch takes at most its share of the
 * query's memory limit: the share of a batch of the query's drivers, or an eighth of the limit where no driver writes
 * batches, see {@link QueryBudget#getBatchByteLimit}. A batch takes the bytes of the values its output holds and the
 * memory the read-back that published them keeps for the batches after it, see {@link RowFetch#getHeldBytes}; the next
 * batch takes the rows that fit the share at the bytes a row of the last one took. Without a limit, or without a
 * tracker, every batch takes the plan's batch row count.
 */
final class EmittedBatches {
    private long peakBytes;
    private int rows = BatchRuntime.BATCH_ROW_COUNT;
    // charges the memory of the open execution, or null
    private @Nullable MemoryTracker tracker;

    /**
     * The bytes the values of the {@code rowCount} rows of {@code view} take in the columns from {@code offset} on, of the
     * types {@code metadata} gives, that {@code retained} locates, every one where it is null, but for the native pages a
     * column maps, see {@link BatchCopier#copyBytes}.
     */
    static long valueBytes(BatchView view, int offset, RecordMetadata metadata, int rowCount, @Nullable RetainedRows retained) {
        long bytes = 0;
        for (int c = 0, n = metadata.getColumnCount(); c < n; c++) {
            final ColumnView column = view.getColumn(offset + c);
            if ((retained == null || retained.isLocated(c)) && !column.isNativePage()) {
                bytes += BatchCopier.copyBytes(column, metadata.getColumnType(c), 0, rowCount);
            }
        }
        return bytes;
    }

    /**
     * The most bytes a batch of the execution took, with the memory its read-back kept.
     */
    long getPeakBytes() {
        return peakBytes;
    }

    /**
     * The rows of the next batch.
     */
    int getRows() {
        return rows;
    }

    /**
     * Records the batch of {@code rowCount} rows the operator emitted last, whose values took {@code valueBytes} and
     * whose read-back keeps {@code heldBytes}, see {@link RowFetch#getHeldBytes}: the next batch takes the rows that fit
     * the share at the bytes a row of it took.
     */
    void measure(int rowCount, long valueBytes, long heldBytes) {
        assert rowCount > 0;
        final long bytes = valueBytes + heldBytes;
        peakBytes = Math.max(peakBytes, bytes);
        final long byteLimit = byteLimit();
        if (byteLimit > 0) {
            rows = DriverSegment.batchRows(byteLimit, (bytes + rowCount - 1) / rowCount);
        }
    }

    /**
     * Binds an execution whose memory {@code tracker} charges, or none: its first batch takes the rows that fit the share
     * at {@code rowBytes} a row, or, where the operator cannot tell the width of its rows, -1, a few rows, which tell it.
     */
    void open(@Nullable MemoryTracker tracker, long rowBytes) {
        this.tracker = tracker;
        final long byteLimit = byteLimit();
        peakBytes = 0;
        rows = byteLimit <= 0 ? BatchRuntime.BATCH_ROW_COUNT
                : rowBytes >= 0 ? DriverSegment.batchRows(byteLimit, rowBytes) : DriverSegment.FIRST_BATCH_ROWS;
    }

    /**
     * The bytes a batch may take now, 0 without a memory limit: the drivers that write batches can change as an
     * execution runs.
     */
    private long byteLimit() {
        if (tracker == null) {
            return 0;
        }
        final long batchByteLimit = tracker.getBudget().getBatchByteLimit();
        return batchByteLimit > 0 ? batchByteLimit : tracker.getEffectiveLimit() / 8;
    }
}
