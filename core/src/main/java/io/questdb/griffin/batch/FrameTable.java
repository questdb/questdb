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

import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursorImpl;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The time frames of a table that the frame lookups of the drivers of an execution share, see {@link FrameLookup}, and
 * that a window join's drivers read, see {@link SharedFrameRows}: the scan of the table, open while any of them holds
 * it, see {@link SharedOpen}, and the frames of its snapshot, which the first of them to ask for builds. The users own
 * the table, and the first to close frees it.
 */
final class FrameTable implements QuietCloseable {
    private final SharedOpen<SqlExecutionContext> opens = new SharedOpen<>(this::open, this::release);
    // the frames, which each execution that asks for them builds again, see #frames
    private final ConcurrentTimeFrameState state = new ConcurrentTimeFrameState();
    private SqlExecutionContext context;
    // the decompressed pages the decode of the largest Parquet frame holds in this execution, or -1 before it is measured
    private long decodePageBytes = -1;
    // the most native bytes the decoded frames of one frame lookup took at once in this execution, 0 before measured
    private long frameBytes;
    private boolean hasFrames;
    private int maxRows;
    private int minRows;
    private TableScan scan;
    private MemoryTracker tracker;
    private int workerCount;

    FrameTable(TableScan scan) {
        this.scan = scan;
    }

    @Override
    public void close() {
        scan = Misc.free(scan);
    }

    /**
     * Binds {@code cursor} to the frames of the open execution.
     */
    void bind(ConcurrentTimeFrameCursorImpl cursor) {
        cursor.of(frames(), (TablePageFrameCursor) scan.getPageFrameCursor(), scan.getMetadata().getTimestampIndex());
    }

    synchronized ConcurrentTimeFrameState frames() {
        if (!hasFrames) {
            try {
                final TablePageFrameCursor cursor = (TablePageFrameCursor) scan.getPageFrameCursor();
                state.setMetadataMemoryTracker(tracker);
                state.of(cursor, scan.getMetadata(), cursor.getColumnMapping(),
                        minRows, maxRows, workerCount, tracker);
                state.setWaitContext(context);
                hasFrames = true;
            } catch (Throwable th) {
                Misc.free(state, th);
                throw th;
            }
        }
        return state;
    }

    /**
     * The decompressed pages that the decode of the largest Parquet frame holds while it decodes, measured once an
     * execution through {@code pool}, which a lookup bound to the execution's frames; 0 for native frames, which decode
     * nothing.
     */
    synchronized long getDecodePageBytes(PageFrameMemoryPool pool) {
        if (decodePageBytes < 0) {
            final PageFrameAddressCache frames = frames().getAddressCache();
            long most = 0;
            if (frames.hasDecodedFrames()) {
                try (ParquetDecodeProgress progress = new ParquetDecodeProgress()) {
                    for (int i = 0, n = frames.getFrameCount(); i < n; i++) {
                        if (frames.getFrameFormat(i) == PartitionFormat.PARQUET) {
                            progress.forget();
                            most = Math.max(most, pool.windowPageBytes(i, null, 0, (int) frames.getFrameSize(i), progress, null));
                        }
                    }
                }
            }
            decodePageBytes = most;
        }
        return decodePageBytes;
    }

    /**
     * The most native bytes the decoded frames of one frame lookup took at once in this execution, as the lookups
     * measured them, see {@link #observeFrameBytes}, or 0 before any did.
     */
    synchronized long getFrameBytes() {
        return frameBytes;
    }

    RecordMetadata getMetadata() {
        return scan.getMetadata();
    }

    /**
     * A symbol table of column {@code column} of the open execution that its caller owns.
     */
    SymbolTable newSymbolTable(int column) {
        return scan.newSymbolTable(column);
    }

    /**
     * A hold of one more user of the table, through which it holds the table open in each execution.
     */
    SharedOpen.Hold<SqlExecutionContext> newHold() {
        return opens.newHold();
    }

    /**
     * Records that the decoded frames of a frame lookup took {@code bytes} at once.
     */
    synchronized void observeFrameBytes(long bytes) {
        frameBytes = Math.max(frameBytes, bytes);
    }

    private void open(SqlExecutionContext context) throws SqlException {
        scan.open(context);
        this.context = context;
        minRows = context.getPageFrameMinRows();
        maxRows = context.getPageFrameMaxRows();
        workerCount = BatchRuntime.driverCount(context);
        tracker = context.getMemoryTracker();
    }

    private @Nullable Throwable release(@Nullable Throwable failure) {
        decodePageBytes = -1;
        frameBytes = 0;
        hasFrames = false;
        state.close();
        state.setMetadataMemoryTracker(null);
        try {
            scan.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        tracker = null;
        context = null;
        return failure;
    }
}
