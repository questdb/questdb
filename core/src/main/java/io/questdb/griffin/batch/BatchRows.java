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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Rows an operator retains, copied in chunks of one batch each and read by their index in append order. Rows with NULL
 * rows keep a row that is NULL in every column as each chunk's first, before the chunk's rows, which the NULL-extended
 * rows of an outer join map onto with the rows of the chunk.
 */
final class BatchRows implements QuietCloseable {
    static final int CHUNK_ROW_COUNT = BatchRuntime.BATCH_ROW_COUNT;
    // the rows the buffers of a chunk first allocate room for
    private final int chunkBufferRows;
    private final ObjList<BatchView> chunks = new ObjList<>();
    private final int columnCount;
    private final BatchCopier copier;
    private final ObjList<BatchView> freeChunks = new ObjList<>();
    // the rows of each chunk before its rows: 1 for its NULL row, else 0
    private final int nullRows;
    // a row that is NULL in every column, which starts each chunk of rows with NULL rows, or null
    private final @Nullable BatchView nullRow;
    private MemoryTracker memoryTracker;
    private BatchView pendingInput;
    private int pendingRow;
    private long size;

    BatchRows(RecordMetadata metadata) throws SqlException {
        this(BatchCopier.forExecution(metadata), metadata.getColumnCount(), false, CHUNK_ROW_COUNT);
    }

    /**
     * Rows of {@code metadata} whose chunks hold few rows at a time, which the buffers of a chunk allocate room for as
     * they come, rather than for a whole chunk at once.
     */
    static BatchRows ofFewRows(RecordMetadata metadata) throws SqlException {
        return new BatchRows(BatchCopier.forExecution(metadata), metadata.getColumnCount(), false, 1);
    }

    /**
     * Rows of {@code metadata}, whose chunks keep a NULL row first with {@code hasNullRows}.
     */
    BatchRows(RecordMetadata metadata, boolean hasNullRows) throws SqlException {
        this(BatchCopier.forExecution(metadata), metadata.getColumnCount(), hasNullRows, CHUNK_ROW_COUNT);
    }

    /**
     * Rows of {@code columnCount} columns, which {@code copier} copies: the copier reads no state, so that the rows of
     * every execution of a plan share the plan's.
     */
    BatchRows(BatchCopier copier, int columnCount) {
        this(copier, columnCount, false, CHUNK_ROW_COUNT);
    }

    private BatchRows(BatchCopier copier, int columnCount, boolean hasNullRows, int chunkBufferRows) {
        this.copier = copier;
        this.chunkBufferRows = chunkBufferRows;
        this.columnCount = columnCount;
        this.nullRows = hasNullRows ? 1 : 0;
        this.nullRow = hasNullRows ? BatchView.nullRow(columnCount) : null;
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
            if (chunk == null || chunk.getRowCount() == nullRows + CHUNK_ROW_COUNT) {
                if (freeChunks.size() > 0) {
                    chunk = freeChunks.popLast();
                } else {
                    chunk = new BatchView(columnCount, nullRows + chunkBufferRows);
                    chunk.open(memoryTracker);
                }
                chunks.add(chunk);
                copier.clear(chunk);
                if (nullRow != null) {
                    copier.append(nullRow, 0, 1, chunk);
                }
            }
            final int count = Math.min(rowHi - rowLo, nullRows + CHUNK_ROW_COUNT - chunk.getRowCount());
            final int start = chunk.getRowCount();
            try {
                copier.append(input, rowLo, rowLo + count, chunk);
            } catch (QueryPendingException e) {
                pendingInput = input;
                pendingRow = rowLo + chunk.getRowCount() - start;
                throw e;
            } finally {
                size += chunk.getRowCount() - start;
            }
            rowLo += count;
        }
    }

    /**
     * Chunk {@code index}, whose rows follow its NULL row when the rows have NULL rows.
     */
    BatchView chunk(int index) {
        return chunks.getQuick(index);
    }

    static int chunkIndex(long row) {
        return (int) (row / CHUNK_ROW_COUNT);
    }

    int chunkCount() {
        return chunks.size();
    }

    void clear() {
        pendingInput = null;
        freeChunks.addAll(chunks);
        chunks.clear();
        size = 0;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, freeChunks);
        freeChunks.clear();
        Misc.free(nullRow);
        CairoException.rethrowCleanupFailure(failure);
    }

    void open(MemoryTracker memoryTracker) {
        this.memoryTracker = memoryTracker;
        for (int i = 0, n = freeChunks.size(); i < n; i++) {
            freeChunks.getQuick(i).open(memoryTracker);
        }
    }

    void discardLastChunk() {
        final BatchView chunk = chunks.popLast();
        size -= chunk.getRowCount() - nullRows;
        chunk.close();
    }

    void position(BatchRecord record, long row) {
        record.of(chunks.getQuick(chunkIndex(row)));
        record.setRow(nullRows + (int) (row % CHUNK_ROW_COUNT));
    }

    void release() {
        CairoException.rethrowCleanupFailure(release(null));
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

    long size() {
        return size;
    }

    static final class FixedWidthState implements QuietCloseable {
        private final ObjList<DirectLongList> chunks = new ObjList<>();
        // the chunks that hold no memory, for the next ones the rows need
        private final ObjList<DirectLongList> freeChunks = new ObjList<>();
        private final long longsPerRow;
        private MemoryTracker tracker;
        private long size;

        FixedWidthState(long longsPerRow) {
            this.longsPerRow = longsPerRow;
        }

        long address(long row) {
            return chunks.getQuick(chunkIndex(row)).getAddress() + (row % CHUNK_ROW_COUNT) * longsPerRow * Long.BYTES;
        }

        long append() {
            if (size % CHUNK_ROW_COUNT == 0) {
                final DirectLongList chunk = freeChunks.size() > 0 ? freeChunks.popLast()
                        : new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
                chunks.add(chunk);
                chunk.setMemoryTracker(tracker);
            }
            final DirectLongList chunk = chunks.getLast();
            chunk.ensureCapacity(longsPerRow);
            chunk.skip(longsPerRow);
            return address(size++);
        }

        @Override
        public void close() {
            for (int i = 0, n = chunks.size(); i < n; i++) {
                if (chunks.getQuick(i) != null) {
                    releaseChunk(i);
                }
            }
            chunks.clear();
            tracker = null;
            size = 0;
        }

        void open(MemoryTracker tracker) {
            this.tracker = tracker;
        }

        void releaseChunk(int chunkIndex) {
            final DirectLongList chunk = chunks.getQuick(chunkIndex);
            chunks.setQuick(chunkIndex, null);
            chunk.close();
            freeChunks.add(chunk);
        }
    }
}
