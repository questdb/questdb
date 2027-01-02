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

import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The input of a stage that reads a batch part by part: a stage that writes values for the rows it reads, in a query with
 * a memory limit, reads as many rows at once as it can write into its share of the limit, see {@link ReadSizes}, one whose
 * rows a later stage multiplies reads as many as the consumer of the chain needs, see {@link #getNeededRows}, and a stage
 * that takes no long batch, see {@link BatchOperator#readsLongBatches}, reads one in batches of the usual size.
 */
public final class SlicedInput {
    private final ReadSizes sizes = new ReadSizes();
    // the rows that the chain had put out before the first read
    private long firstRowsOut;
    // whether what the stage wrote before told the rows that it reads now
    private boolean isSized;
    // the most rows it reads at once now
    private int maxRows;
    private @Nullable PlanAnalysis metrics;
    // the first of the rows that the stage reads now
    private int row;
    // their number, 0 before the stage reads the rows from row on
    private int rowCount;
    // the rows that the stage read in the execution
    private long rowsRead;
    // a part of a batch, made as the stage first reads one
    private BatchView slice;

    /**
     * The stage wrote {@code written} bytes for the rows it reads now.
     */
    void add(long written) {
        sizes.add(written);
        if (isSized && metrics != null) {
            metrics.maxMetric(PlanAnalysis.Metric.SIZED_BATCH_BYTES, written);
            metrics.maxMetric(PlanAnalysis.Metric.SIZED_READ_ROWS, rowCount);
        }
    }

    public void clear() {
        row = 0;
        rowCount = 0;
        maxRows = 0;
        sizes.reset();
    }

    /**
     * Drops any in-flight slice of the current batch while preserving the measured row width across morsels
     * when the last read completed normally.
     */
    public void leaveBatch() {
        if (rowCount > 0) {
            sizes.begin(0);
        }
        row = 0;
        rowCount = 0;
    }

    /**
     * The most rows of a read that the stage writes values for at once.
     */
    int getMaxRows() {
        return maxRows > 0 ? Math.min(maxRows, BatchRuntime.BATCH_ROW_COUNT) : BatchRuntime.BATCH_ROW_COUNT;
    }

    /**
     * The rows that the stage has to read next for a consumer of the chain that reads {@code rowsLeft} more rows, of which
     * the chain put out {@code rowsOut} so far: as many as give it those at the mean of the rows read before, at least one,
     * and one at first. As long as they gave it none, each read takes as many as all before.
     */
    int getNeededRows(long rowsLeft, long rowsOut) {
        if (rowsRead == 0) {
            firstRowsOut = rowsOut;
        }
        final long given = rowsOut - firstRowsOut;
        final double rows = given > 0 ? Math.ceil((double) rowsLeft * rowsRead / given) : rowsRead;
        return (int) Math.clamp(rows, 1, BatchRuntime.BATCH_ROW_COUNT);
    }

    /**
     * The stage read its rows of {@code batch}. Returns whether the batch has more.
     */
    boolean next(BatchView batch) {
        row += rowCount;
        rowCount = 0;
        if (row < batch.getRowCount()) {
            return true;
        }
        row = 0;
        return false;
    }

    /**
     * The rows of {@code batch} that the stage reads now, the same ones until {@link #next}, at most {@code rowLimit}. The
     * stage is to write at most {@code byteLimit} bytes for them, or as many as it needs for 0, and declares to write
     * {@code rowBytes} for a row, or -1.
     */
    BatchView of(BatchView batch, long byteLimit, long rowBytes, int rowLimit) {
        final int batchRows = batch.getRowCount();
        if (rowCount == 0 && batchRows > 0) {
            isSized = byteLimit > 0 && sizes.hasRead();
            maxRows = Math.max(1, byteLimit == 0 ? rowLimit
                    : Math.min(rowLimit, isSized ? sizes.getRows(byteLimit) : DriverSegment.firstBatchRows(byteLimit, rowBytes)));
            rowCount = Math.min(batchRows - row, maxRows);
            rowsRead += rowCount;
            sizes.begin(rowCount);
            if (rowCount < batchRows) {
                if (slice == null || slice.getColumnCount() != batch.getColumnCount()) {
                    slice = new BatchView(batch.getColumnCount());
                }
                slice.slice(batch, row, rowCount);
            }
        }
        return rowCount < batchRows ? slice : batch;
    }

    /**
     * Begins an execution.
     */
    public void open(@Nullable PlanAnalysis metrics) {
        clear();
        this.metrics = metrics;
        rowsRead = 0;
    }

    @TestOnly
    public void addForTesting(long written) {
        add(written);
    }

    @TestOnly
    public int getMaxRowsForTesting() {
        return getMaxRows();
    }

    @TestOnly
    public boolean nextForTesting(BatchView batch) {
        return next(batch);
    }

    @TestOnly
    public BatchView ofForTesting(BatchView batch, long byteLimit, long rowBytes, int rowLimit) {
        return of(batch, byteLimit, rowBytes, rowLimit);
    }
}
