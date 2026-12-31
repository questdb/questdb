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

package io.questdb.cairo.lv;

import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.LiveViewScan;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

final class LiveViewBatchInput implements NoRandomAccessRecordCursor {
    private LiveViewWindow anchor;
    private BatchView batch;
    private BoundaryFreezingCursor boundaries;
    private SqlExecutionCircuitBreaker breaker;
    private boolean done;
    private LiveViewScan frames;
    private BatchRecord raw;
    private boolean ownsFrames;
    private int row;
    private long scanned;

    @Override
    public void close() {
        anchor = null;
        batch = null;
        boundaries = null;
        final LiveViewScan previous = frames;
        frames = null;
        raw = null;
        if (ownsFrames) {
            ownsFrames = false;
            Misc.free(previous);
        }
    }

    @Override
    public Record getRecord() {
        return raw;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return frames.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        if (!hasBatch()) {
            return false;
        }
        advanceWindowRow();
        return true;
    }

    void advanceWindowRow() {
        advance();
        if (boundaries != null) {
            if (frames.getProjectedTimestampIndex() >= 0) {
                boundaries.beforeTimestamp(raw.getTimestamp(frames.getProjectedTimestampIndex()));
            } else {
                boundaries.beforeRow(raw);
            }
        }
        if (anchor != null) {
            anchor.processRow(raw);
        }
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return frames.newSymbolTable(columnIndex);
    }

    void of(LiveViewScan frames, SqlExecutionContext context) {
        this.frames = frames;
        this.raw = frames.getRecord();
        this.breaker = context.getCircuitBreaker();
        this.anchor = null;
        this.boundaries = null;
        reset();
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    void project(@Nullable BoundaryFreezingCursor boundaries, @Nullable LiveViewWindow anchor,
                 SqlExecutionContext context) throws SqlException {
        this.boundaries = boundaries;
        this.anchor = anchor;
        if (anchor != null) {
            anchor.init(frames, context);
        }
    }

    void ownFrames() {
        ownsFrames = true;
    }

    boolean hasRowDrainBoundary() {
        return boundaries != null && boundaries.hasRowDrain();
    }

    @Nullable BatchView nextWindowInput() {
        return hasBatch() ? batch : null;
    }

    int nextRowIndex() {
        return row;
    }

    long scanned() {
        return scanned(batch, row - 1);
    }

    long scanned(@Nullable BatchView view, int rowIndex) {
        return frames.hasPushedFilter() ? frames.filteredScanRows(view, rowIndex) : scanned;
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void skipRows(Counter count, long maxRowsAfterSkip) {
        while (count.get() > 0 && hasBatch()) {
            advance();
            count.dec();
        }
    }

    void skipRawRows(long count) {
        assert batch == null && !done;
        frames.skipRawRows(count);
    }

    @Override
    public void toTop() {
        frames.toTop();
        reset();
        if (anchor != null) {
            anchor.onCursorReopen();
        }
    }

    private boolean hasBatch() {
        while (!done && (batch == null || row == batch.getRowCount())) {
            breaker.statefulThrowExceptionIfTrippedOrYield();
            batch = frames.nextBatch();
            done = batch == null;
            if (!done) {
                raw.of(batch);
                row = 0;
            }
        }
        return !done;
    }

    private void advance() {
        breaker.statefulThrowExceptionIfTrippedOrYield();
        raw.setRow(row++);
        scanned++;
    }

    private void reset() {
        batch = null;
        done = false;
        scanned = 0;
        row = 0;
    }
}
