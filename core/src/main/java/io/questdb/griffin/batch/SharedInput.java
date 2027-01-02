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

import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Some columns of rows that other consumers of the execution read too, see {@link SharedRows}, as the input of a segment.
 * The first segment of the execution to start computes the rows, see {@link #complete}. The input owns the rows with their
 * other readers.
 */
abstract class SharedInput<R extends SharedRows> implements SegmentInput {
    final HeldWork.Held producerHold = this::yieldProducer;
    final R rows;
    private final IntList columnIndexes;
    // the columns of the input that are SYMBOLs
    private final IntList symbolColumns = new IntList();
    // the wait for the reader that computes the rows
    private final ProgressWait wait;
    // guarded by rows once the input opened
    private boolean isComplete;
    // guarded by rows once the input opened
    private boolean isFinished;
    private volatile boolean isOpen;

    /**
     * The columns at {@code columnIndexes} of {@code rows}, rows of {@code metadata}.
     */
    SharedInput(R rows, RecordMetadata metadata, IntList columnIndexes) {
        this.rows = rows;
        this.columnIndexes = columnIndexes;
        this.wait = rows.newReaderWait();
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(columnIndexes.getQuick(i)))) {
                symbolColumns.add(i);
            }
        }
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        isOpen = true;
        isFinished = false;
        isComplete = false;
        wait.of(open.getExecutionContext());
        rows.beginOpen(open);
    }

    @Override
    public final void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (SegmentScheduler.markVisited(rows)) {
            rows.getProducer().collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public final boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return SegmentScheduler.markVisited(rows) && rows.getProducer().hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public final long calculateSize() {
        return -1;
    }

    @Override
    public final void close() {
        CairoException.rethrowCleanupFailure(rows.free(release(null)));
    }

    @Override
    public final void finishRead() {
        CairoException.rethrowCleanupFailure(rows.finish(this, null));
    }

    @Override
    public final boolean needsPreparation(int phase) {
        return true;
    }

    @Override
    public final @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        wait.close();
        return rows.release(rows.finish(this, failure));
    }

    @Override
    public final long reportedSize() {
        return -1;
    }

    /**
     * Lets go of the rows, or leaves their computation to another reader, unless the drivers may read them.
     */
    @Override
    public void stop() {
        if (isOpen) {
            rows.stopIfIncomplete(this);
        }
    }

    /**
     * Computes the rows, or waits until another consumer has. Returns {@code true} once the rows are complete, or
     * {@code false} if this reader already finished. It may return with saved state after registering a task wait,
     * and the next call goes on.
     */
    final boolean complete() {
        return rows.complete(this, wait);
    }

    /**
     * Ends the read of the rows, which guard the call; false when it has ended already.
     */
    final boolean endRead() {
        if (isFinished) {
            return false;
        }
        isFinished = true;
        return true;
    }

    /**
     * Whether this reader has transitioned to reading the completed rows, guarded by {@link #rows}.
     */
    final boolean isComplete() {
        return isComplete;
    }

    /**
     * Whether the read of the rows, which guard the call, has ended.
     */
    final boolean isFinished() {
        return isFinished;
    }

    final boolean isOpen() {
        return isOpen;
    }

    /**
     * Marks this reader as having observed the completed rows, guarded by {@link #rows}.
     */
    final void markComplete() {
        isComplete = true;
    }

    private @Nullable Throwable yieldProducer(@Nullable Throwable failure) {
        return rows.yieldProducer(this, failure);
    }

    /**
     * The source of one driver, which reads the columns of the input from the batches of the rows.
     */
    abstract class Reader implements DriverSource {
        private final SegmentSymbols symbols = new SegmentSymbols(this, false);
        private final BatchView view = new BatchView(columnIndexes.size());

        @Override
        public void beginOpen(BatchOpen open) {
            symbols.open(symbolColumns);
        }

        @Override
        public final void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(symbols.release(null), view));
        }

        @Override
        public final SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getSymbolTable(columnIndex);
        }

        @Override
        public final SymbolTable newSymbolTable(int columnIndex) {
            return rows.newSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return view.release(symbols.release(failure));
        }

        /**
         * The columns of the input over the rows of {@code batch}, which stay where they are.
         */
        final BatchView viewOf(BatchView batch) {
            for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                view.getColumn(i).copyFrom(batch.getColumn(columnIndexes.getQuick(i)));
            }
            symbols.apply(view, symbolColumns);
            view.passRows(batch);
            return view;
        }
    }
}
