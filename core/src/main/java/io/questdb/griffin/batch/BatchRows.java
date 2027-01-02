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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.QueryPendingException;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Rows an operator retains, copied in chunks of one batch each at most, which their owner reads chunk by chunk.
 */
final class BatchRows implements QuietCloseable {
    private static final int CHUNK_ROW_COUNT = BatchRuntime.BATCH_ROW_COUNT;
    // the rows the buffers of a chunk first allocate room for
    private final int chunkBufferRows;
    private final ObjList<BatchView> chunks = new ObjList<>();
    private final int columnCount;
    private final BatchCopier copier;
    private final ObjList<BatchView> freeChunks = new ObjList<>();
    // the next row starts a chunk, see #endChunk
    private boolean isChunkEnded;
    private MemoryTracker memoryTracker;
    private BatchView pendingInput;
    private int pendingRow;

    /**
     * Rows of {@code columnCount} columns, which {@code copier} copies, whose owner ends a chunk with each morsel, see
     * {@link #endChunk}: as a morsel may leave few rows, the buffers of a chunk allocate room for them as they come.
     */
    static BatchRows ofMorsels(BatchCopier copier, int columnCount) {
        return new BatchRows(copier, columnCount, 1);
    }

    /**
     * Rows of {@code columnCount} columns, which {@code copier} copies: the copier reads no state, so that the rows of
     * every execution of a plan share the plan's.
     */
    BatchRows(BatchCopier copier, int columnCount) {
        this(copier, columnCount, CHUNK_ROW_COUNT);
    }

    private BatchRows(BatchCopier copier, int columnCount, int chunkBufferRows) {
        this.copier = copier;
        this.chunkBufferRows = chunkBufferRows;
        this.columnCount = columnCount;
    }

    void append(BatchView input) {
        append(input, 0, input.getRowCount());
    }

    void append(BatchView input, int rowLo, int rowHi) {
        if (pendingInput != null) {
            assert input == pendingInput && rowLo <= pendingRow && pendingRow < rowHi;
            rowLo = pendingRow;
            pendingInput = null;
        }
        while (rowLo < rowHi) {
            BatchView chunk = chunks.size() > 0 ? chunks.getLast() : null;
            if (chunk == null || isChunkEnded || chunk.getRowCount() == CHUNK_ROW_COUNT) {
                isChunkEnded = false;
                if (freeChunks.size() > 0) {
                    chunk = freeChunks.popLast();
                } else {
                    chunk = new BatchView(columnCount, chunkBufferRows);
                    chunk.open(memoryTracker);
                }
                chunks.add(chunk);
                copier.clear(chunk);
            }
            final int count = Math.min(rowHi - rowLo, CHUNK_ROW_COUNT - chunk.getRowCount());
            final int start = chunk.getRowCount();
            try {
                copier.append(input, rowLo, rowLo + count, chunk);
            } catch (QueryPendingException e) {
                pendingInput = input;
                pendingRow = rowLo + chunk.getRowCount() - start;
                throw e;
            }
            rowLo += count;
        }
    }

    BatchView chunk(int index) {
        return chunks.getQuick(index);
    }

    int chunkCount() {
        return chunks.size();
    }

    void clear() {
        isChunkEnded = false;
        pendingInput = null;
        freeChunks.addAll(chunks);
        chunks.clear();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, freeChunks);
        freeChunks.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Makes the next row the first of a chunk.
     */
    void endChunk() {
        isChunkEnded = true;
    }

    void open(MemoryTracker memoryTracker) {
        this.memoryTracker = memoryTracker;
        for (int i = 0, n = freeChunks.size(); i < n; i++) {
            freeChunks.getQuick(i).open(memoryTracker);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        clear();
        for (int i = 0, n = freeChunks.size(); i < n; i++) {
            try {
                freeChunks.getQuick(i).release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        memoryTracker = null;
        return failure;
    }
}
