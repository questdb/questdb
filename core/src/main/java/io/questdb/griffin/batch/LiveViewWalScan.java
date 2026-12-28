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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.lv.WalSegmentPageFrameCursor;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The read of a slice of a live view's WAL: batches over the pages of the WAL segment's frame, which the read borrows,
 * as the base rows they are, or through the view's input, see {@link LiveViewWalInput}. The read reuses what it built
 * for the next slice, so reading a commit allocates nothing.
 */
public final class LiveViewWalScan extends LiveViewScan {
    private final BatchView frameBatch;
    private final RecordMetadata metadata;
    private SqlExecutionContext context;
    private WalSegmentPageFrameCursor cursor;
    private PageFrame frame;
    // the input of the view the read goes through, or null for the base rows as they are
    private @Nullable LiveViewWalInput input;
    // the row of the frame the read serves next
    private long offset;
    private BatchOpen open;

    public LiveViewWalScan(RecordMetadata metadata) {
        this.metadata = metadata;
        this.frameBatch = new BatchView(metadata.getColumnCount());
    }

    @Override
    public void close() {
        end();
        context = null;
        cursor = null;
        frame = null;
        Throwable failure = null;
        if (input != null) {
            try {
                input.release();
            } catch (Throwable th) {
                failure = th;
            }
            input = null;
        }
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input != null ? input.getPipeline().getSymbolTable(columnIndex) : cursor.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input != null ? input.getPipeline().newSymbolTable(columnIndex) : cursor.newSymbolTable(columnIndex);
    }

    /**
     * Reads the base rows of the frame of {@code cursor} as they are.
     */
    public void ofWal(WalSegmentPageFrameCursor cursor) {
        this.cursor = cursor;
        frame = cursor.next();
        offset = 0;
        begin(false, -1);
    }

    /**
     * Reads the rows of the frame of {@code cursor} through {@code input}, the view's input, or as they are when it is
     * null.
     */
    public void ofWal(WalSegmentPageFrameCursor cursor, @Nullable LiveViewWalInput input, SqlExecutionContext context) throws SqlException {
        ofWal(cursor);
        if (input != null) {
            this.input = input;
            this.context = context;
            begin(input.hasFilter(), input.getProjectedTimestampIndex());
            try {
                input.bind(this, context);
            } catch (Throwable th) {
                Misc.free(this, th);
                throw th;
            }
        }
    }

    @Override
    public long size() {
        return isFiltered ? -1 : cursor.size();
    }

    @Override
    @Nullable BatchView readBatch() {
        return input == null ? nextWalBatch() : input.getPipeline().next();
    }

    @Override
    long readRows() {
        return offset;
    }

    @Override
    void rewind() {
        offset = 0;
        if (input != null) {
            try {
                input.rewind(context);
            } catch (SqlException e) {
                throw CairoException.nonCritical().put(e.getFlyweightMessage());
            }
        }
    }

    @Override
    void skipReadRows(long count) {
        offset = count;
    }

    /**
     * The next batch of the base rows of the frame, or null once the read has served them.
     */
    @Nullable BatchView nextWalBatch() {
        if (frame == null || offset >= frame.getPartitionHi()) {
            return null;
        }
        final int count = (int) Math.min(frame.getPartitionHi() - offset, BatchRuntime.BATCH_ROW_COUNT);
        for (int i = 0, n = frameBatch.getColumnCount(); i < n; i++) {
            final int type = metadata.getColumnType(i);
            final boolean variable = ColumnType.isVarSize(type);
            final long dataOffset = variable ? 0 : offset << ColumnType.pow2SizeOf(type);
            final long auxOffset = variable ? ColumnType.getDriver(type).getAuxVectorOffset(offset) : 0;
            final ColumnView column = frameBatch.getColumn(i);
            column.of(ColumnView.layoutOf(type, false), frame.getPageAddress(i) + dataOffset, frame.getPageSize(i) - dataOffset,
                    frame.getAuxPageAddress(i) + auxOffset, frame.getAuxPageSize(i) - auxOffset, cursor.getSymbolTable(i));
            column.markLasting();
            column.mapIdentity(0);
            column.isNativePage = true;
        }
        if (isFiltered) {
            frameBatch.setRowIds(offset, -1).mapIdentity(0);
        }
        offset += count;
        frameBatch.setRowCount(count);
        return frameBatch;
    }

    BatchOpen walOpen(SqlExecutionContext context) {
        if (open == null || open.getExecutionContext() != context) {
            open = new BatchOpen(context);
        }
        return open;
    }

    PageFrameCursor walSymbols() {
        return cursor;
    }
}
