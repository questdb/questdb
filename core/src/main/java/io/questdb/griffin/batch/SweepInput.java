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

import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;

/**
 * One input of an ordered sweep over two inputs, or the input a join reads in full before it sweeps: the batch it reads
 * and the row the sweep reached there. {@link #ensureRow} holds the rule of {@link BatchSource#next()} that a source
 * delivers the rows it produced before it starts a read that can wait: while the sweep holds output, it reads no further
 * batch, so the sweep returns its output and asks again on the next call.
 */
final class SweepInput implements QuietCloseable {
    private final BatchPipeline pipeline;
    private final BatchRecord record = new BatchRecord();
    // the multiplier of the timestamps onto the scale of the sweep's other input
    private final long scale;
    private final int timestampIndex;
    private @Nullable BatchView batch;
    private boolean isDone;
    private int row;

    /**
     * {@code timestampIndex}: the column of the timestamps the sweep orders by, which {@code scale} multiplies onto the
     * scale of the other input, or -1 for an input whose rows the join reads by position alone.
     */
    SweepInput(BatchPipeline pipeline, int timestampIndex, long scale) {
        this.pipeline = pipeline;
        this.timestampIndex = timestampIndex;
        this.scale = scale;
    }

    @Override
    public void close() {
        batch = null;
        record.close();
    }

    /**
     * Moves past the current row.
     */
    void advance() {
        advanceTo(row + 1);
    }

    /**
     * Moves to row {@code row} of the batch; at the batch's end the next {@link #ensureRow} reads the next batch.
     */
    void advanceTo(int row) {
        assert batch != null && row <= batch.getRowCount();
        this.row = row;
        if (row == batch.getRowCount()) {
            batch = null;
        }
    }

    /**
     * The batch of the current row, borrowed until the next read.
     */
    BatchView batch() {
        assert batch != null;
        return batch;
    }

    /**
     * Whether the input has a current row: reads the next batch once the last one is consumed, unless the input ended
     * or {@code hasOutput}, the sweep holding output that a read that waits would hold back. A wait of the read leaves
     * the input as it was, and the call is repeated.
     */
    boolean ensureRow(boolean hasOutput) {
        if (batch != null) {
            return true;
        }
        if (isDone || hasOutput) {
            return false;
        }
        final BatchView next = pipeline.next();
        if (next == null) {
            isDone = true;
            return false;
        }
        batch = next;
        record.of(next);
        row = 0;
        return true;
    }

    /**
     * Whether the input ended, once {@link #ensureRow} found no further batch.
     */
    boolean isDone() {
        return isDone;
    }

    /**
     * Readies the input for an execution, before its first read.
     */
    void open() {
        batch = null;
        isDone = false;
        row = 0;
    }

    /**
     * The record of the batch, at the row it was last set to.
     */
    BatchRecord record() {
        return record;
    }

    /**
     * Lets go of the batch, which the pipeline's release frees.
     */
    void release() {
        batch = null;
    }

    int row() {
        return row;
    }

    int rowCount() {
        assert batch != null;
        return batch.getRowCount();
    }

    /**
     * The timestamp of the current row, on the scale of the sweep.
     */
    long timestamp() {
        return timestamp(row);
    }

    /**
     * The timestamp of row {@code row} of the batch, on the scale of the sweep.
     */
    long timestamp(int row) {
        assert timestampIndex >= 0;
        return scaleTimestamp(record.at(row).getTimestamp(timestampIndex), scale);
    }
}
