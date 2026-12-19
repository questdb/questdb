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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Merges sources, each in the order of the same timestamp column, into that order, with legacy's heap over their head
 * rows: of rows with equal timestamps, an earlier source's come first. The plan describes a merge of merges in the same
 * order as one merge of all their sources, see {@link MergeDescriptor}. Interleaved rows are copied into an owned batch,
 * each once; the rows of the last source left pass through. A call reads every batch it merges before it copies a row,
 * so a pause leaves no output behind.
 */
public final class BatchMerge implements BatchSource {
    // the current batch of each source, null when the source needs its next batch or has ended
    private final ObjList<BatchView> batches = new ObjList<>();
    private final BatchCopier copier;
    private final BitSet ended = new BitSet();
    // the timestamp of each source's head row
    private final LongList heads = new LongList();
    // the sources with a current batch, a min-heap by head row
    private final IntList heap = new IntList();
    private final boolean isAscending;
    private final BatchView output;
    private final ObjList<BatchRecord> records = new ObjList<>();
    // the head row of each source's current batch
    private final IntList rows = new IntList();
    private final BatchView slice;
    private final ObjList<BatchSource> sources;
    private final int timestampIndex;

    /**
     * Owns {@code sources} once constructed.
     */
    public BatchMerge(RecordMetadata metadata, ObjList<BatchSource> sources, int timestampIndex, boolean isAscending) throws SqlException {
        this(metadata, BatchCopier.forExecution(metadata), sources, timestampIndex, isAscending);
    }

    /**
     * {@code copier}: the copier of rows of {@code metadata}, which reads no state, so that the merges of every execution
     * of a plan share the plan's.
     */
    BatchMerge(RecordMetadata metadata, BatchCopier copier, ObjList<BatchSource> sources, int timestampIndex, boolean isAscending) {
        assert ColumnType.isTimestamp(metadata.getColumnType(timestampIndex));
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            // the copy keeps one symbol table per column, which the branches do not share
            assert !ColumnType.isSymbol(metadata.getColumnType(i));
        }
        this.timestampIndex = timestampIndex;
        this.isAscending = isAscending;
        this.copier = copier;
        this.output = BatchView.ofBatches(metadata.getColumnCount());
        this.slice = new BatchView(metadata.getColumnCount());
        this.sources = sources;
        for (int i = 0, n = sources.size(); i < n; i++) {
            records.add(new BatchRecord());
        }
        batches.setPos(sources.size());
        heads.setPos(sources.size());
        rows.setPos(sources.size());
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        output.open(executionContext.getMemoryTracker());
        reset();
        for (int i = 0, n = sources.size(); i < n; i++) {
            open.then(sources.getQuick(i)::beginOpen);
        }
    }

    @Override
    public long calculateSize() {
        long size = 0;
        for (int i = 0, n = sources.size(); i < n; i++) {
            size = BatchSource.unionSize(size, sources.getQuick(i).calculateSize());
        }
        return size;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, sources);
        sources.clear();
        failure = Misc.freeObjListBestEffort(failure, records);
        failure = Misc.freeBestEffort(failure, output);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, slice));
    }

    @Override
    public void finishRead() {
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).finishRead();
        }
    }

    @Override
    public @Nullable BatchView next() {
        copier.clear(output);
        for (int i = 0, n = sources.size(); i < n; i++) {
            if (batches.getQuick(i) == null && !ended.get(i)) {
                final BatchView batch = sources.getQuick(i).next();
                if (batch == null) {
                    ended.set(i);
                } else {
                    batches.setQuick(i, batch);
                    records.getQuick(i).of(batch);
                    rows.setQuick(i, 0);
                    heads.setQuick(i, timestamp(i, 0));
                    heap.add(i);
                    siftUp(heap.size() - 1);
                }
            }
        }
        if (heap.size() == 0) {
            return null;
        }
        if (heap.size() == 1) {
            return rest(heap.getQuick(0));
        }
        while (output.getRowCount() < BatchRuntime.BATCH_ROW_COUNT) {
            final int source = heap.getQuick(0);
            final int next = heap.size() > 2 && isBefore(heap.getQuick(2), heap.getQuick(1)) ? heap.getQuick(2) : heap.getQuick(1);
            final BatchView batch = batches.getQuick(source);
            final int rowLo = rows.getQuick(source);
            final int rowHi = Math.min(batch.getRowCount(), rowLo + BatchRuntime.BATCH_ROW_COUNT - output.getRowCount());
            // the head row ranks first; the rows after it follow while they rank before the next source's head
            int row = rowLo + 1;
            while (row < rowHi && isBefore(source, timestamp(source, row), next)) {
                row++;
            }
            copier.append(batch, rowLo, row, output);
            if (row == batch.getRowCount()) {
                // the source's next batch may rank before the other heads, so it must be read first
                batches.setQuick(source, null);
                removeHead();
                break;
            }
            rows.setQuick(source, row);
            heads.setQuick(source, timestamp(source, row));
            siftDown();
        }
        return output;
    }

    @Override
    public long reportedSize() {
        long size = 0;
        for (int i = 0, n = sources.size(); i < n; i++) {
            size = BatchSource.unionSize(size, sources.getQuick(i).reportedSize());
        }
        return size;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0, n = sources.size(); i < n; i++) {
            failure = BatchSource.releaseSafely(sources.getQuick(i), failure);
        }
        output.release();
        reset();
        return failure;
    }

    @Override
    public void stop() {
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).stop();
        }
    }

    private boolean isBefore(int source, int other) {
        return isBefore(source, heads.getQuick(source), other);
    }

    private boolean isBefore(int source, long timestamp, int other) {
        final long bound = heads.getQuick(other);
        if (timestamp != bound) {
            return isAscending ? timestamp < bound : timestamp > bound;
        }
        return source < other;
    }

    private void removeHead() {
        final int last = heap.size() - 1;
        heap.setQuick(0, heap.getQuick(last));
        heap.setPos(last);
        if (last > 0) {
            siftDown();
        }
    }

    private void reset() {
        for (int i = 0, n = batches.size(); i < n; i++) {
            batches.setQuick(i, null);
        }
        ended.clear();
        heap.clear();
    }

    /**
     * Returns the rows of the source's batch from its head row on, which no other source, all ended, interleaves.
     */
    private BatchView rest(int source) {
        final BatchView batch = batches.getQuick(source);
        final int rowLo = rows.getQuick(source);
        batches.setQuick(source, null);
        heap.clear();
        if (rowLo == 0) {
            return batch;
        }
        for (int i = 0, n = slice.getColumnCount(); i < n; i++) {
            slice.getColumn(i).copyFrom(batch.getColumn(i), rowLo);
        }
        slice.setRowCount(batch.getRowCount() - rowLo);
        return slice;
    }

    private void siftDown() {
        final int source = heap.getQuick(0);
        final int size = heap.size();
        int parent = 0;
        while (true) {
            final int left = 2 * parent + 1;
            if (left >= size) {
                break;
            }
            final int right = left + 1;
            final int child = right < size && isBefore(heap.getQuick(right), heap.getQuick(left)) ? right : left;
            if (!isBefore(heap.getQuick(child), source)) {
                break;
            }
            heap.setQuick(parent, heap.getQuick(child));
            parent = child;
        }
        heap.setQuick(parent, source);
    }

    private void siftUp(int child) {
        final int source = heap.getQuick(child);
        while (child > 0) {
            final int parent = (child - 1) >>> 1;
            final int parentSource = heap.getQuick(parent);
            if (!isBefore(source, parentSource)) {
                break;
            }
            heap.setQuick(child, parentSource);
            child = parent;
        }
        heap.setQuick(child, source);
    }

    private long timestamp(int source, int row) {
        final BatchRecord record = records.getQuick(source);
        record.setRow(row);
        return record.getTimestamp(timestampIndex);
    }
}
