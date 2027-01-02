/*******************************************************************************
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

import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import org.jetbrains.annotations.Nullable;

/**
 * A read of the rows of a live view's base for the view's window stage, which its caller takes in batches or row by row:
 * the frames of a range of the applied base, see {@link LiveViewFrameScan}, or a slice of the base's WAL, see
 * {@link LiveViewWalScan}. A read that filters its rows gives each row its position in the read, counting the rows the
 * filter rejected, so its caller resumes the read after the rows it consumed, see {@link #filteredScanRows}.
 */
public abstract sealed class LiveViewScan implements NoRandomAccessRecordCursor permits LiveViewFrameScan, LiveViewWalScan {
    final BatchRecord record = new BatchRecord();
    BatchView batch;
    boolean isFiltered;
    boolean isStarted;
    int projectedTimestampIndex = -1;
    int row;
    long skipped;

    /**
     * The rows of the read up to and including row {@code row} of {@code view}, a batch it delivered, or, for a null
     * view, every row it has read; neither counts the rows skipped before the read started, see {@link #skipRawRows}.
     * Call it for a read that filters its rows.
     */
    public long filteredScanRows(@Nullable BatchView view, int row) {
        assert isFiltered;
        if (view == null) {
            return Math.max(0, readRows() - skipped);
        }
        return view.getRowId(row) + 1 - skipped;
    }

    /**
     * The column of the designated timestamp among the delivered rows, or -1 when the read delivers the base rows as
     * they are.
     */
    public int getProjectedTimestampIndex() {
        return projectedTimestampIndex;
    }

    @Override
    public BatchRecord getRecord() {
        return record;
    }

    @Override
    public boolean hasNext() {
        if (!ensureRows()) {
            return false;
        }
        advanceRows(1);
        return true;
    }

    /**
     * Whether the read filters the rows it delivers, see {@link #filteredScanRows}.
     */
    public boolean hasPushedFilter() {
        return isFiltered;
    }

    /**
     * The next batch of the read, or null at its end.
     */
    public @Nullable BatchView nextBatch() {
        isStarted = true;
        return readBatch();
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    /**
     * Starts the read after its first {@code count} rows, before any filter; call it before the read starts.
     */
    public void skipRawRows(long count) {
        assert !isStarted;
        skipReadRows(count);
        skipped = count;
    }

    @Override
    public void skipRows(Counter count, long maxRowsAfterSkip) {
        final long size = size();
        if (!isStarted && size >= 0) {
            final long n = Math.min(count.get(), size - skipped);
            skipRawRows(skipped + n);
            count.dec(n);
        } else {
            while (count.get() > 0 && ensureRows()) {
                final int n = (int) Math.min(batch.getRowCount() - row, count.get());
                advanceRows(n);
                count.dec(n);
            }
        }
    }

    @Override
    public void toTop() {
        if (isStarted || skipped > 0) {
            batch = null;
            isStarted = false;
            rewind();
            skipped = 0;
        }
    }

    /**
     * Starts a read of the base: no batch delivered, no row skipped.
     */
    void begin(boolean isFiltered, int projectedTimestampIndex) {
        this.isFiltered = isFiltered;
        this.projectedTimestampIndex = projectedTimestampIndex;
        batch = null;
        isStarted = false;
        skipped = 0;
    }

    /**
     * Ends the read: the scan delivers nothing until it begins another.
     */
    void end() {
        batch = null;
        isFiltered = false;
        projectedTimestampIndex = -1;
        record.of(null);
    }

    abstract @Nullable BatchView readBatch();

    /**
     * The rows the read has read once it delivered its last row, counting those it skipped.
     */
    abstract long readRows();

    /**
     * Starts the read over from its first row.
     */
    abstract void rewind();

    abstract void skipReadRows(long count);

    private void advanceRows(int count) {
        row += count;
        record.setRow(row - 1);
    }

    private boolean ensureRows() {
        if (batch == null || row == batch.getRowCount()) {
            batch = nextBatch();
            if (batch == null) {
                return false;
            }
            record.of(batch);
            row = 0;
        }
        return true;
    }
}
