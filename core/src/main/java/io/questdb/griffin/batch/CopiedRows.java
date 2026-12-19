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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * The rows of a pipeline, copied by batch as they are read, see {@link #extend()}. A range is a chunk of the copy, whose
 * physical row 0 is a NULL row and whose rows follow it, see {@link BatchRows}, and which batches can reference until
 * the rows are released. A row error of the pipeline after the rows it gave ends the copy, which keeps the error for the
 * reader that reaches the end, see {@link #checkEnd()}.
 */
class CopiedRows extends RowAccess.Rows {
    final BatchPipeline pipeline;
    final BatchRows rows;
    private final Consumer<BatchView> appender = this::append;
    private final AsyncQueryErrorState endError = new AsyncQueryErrorState();
    private final RecordMetadata metadata;

    /**
     * The copy of the rows of {@code pipeline}, rows of {@code metadata}. Takes {@code pipeline}.
     */
    CopiedRows(BatchPipeline pipeline, RecordMetadata metadata) throws SqlException {
        this.pipeline = pipeline;
        this.metadata = metadata;
        this.rows = new BatchRows(metadata, true);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(free(null));
    }

    @Override
    long calculateSize() {
        return pipeline.calculateSize();
    }

    @Override
    void checkEnd() {
        if (endError.hasError()) {
            endError.throwError();
        }
    }

    @Override
    boolean extend() {
        try {
            return pipeline.advance(appender);
        } catch (CairoException | ImplicitCastException | NumericException e) {
            BatchOperator.checkRowError(e);
            endError.setError(e);
            return false;
        }
    }

    @Override
    long getRowCount() {
        return rows.size();
    }

    @Override
    boolean hasFailedEnd() {
        return endError.hasError();
    }

    @Override
    RowAccess newAccess() {
        return new Access(this);
    }

    @Override
    void openRows(BatchOpen open) throws SqlException {
        rows.open(open.getExecutionContext().getMemoryTracker());
        pipeline.beginOpen(open);
    }

    @Override
    @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        endError.clear();
        failure = rows.release(failure);
        return pipeline.release(failure);
    }

    @Override
    long reportedSize() {
        return pipeline.reportedSize();
    }

    /**
     * Copies the rows of a batch of the pipeline.
     */
    void append(BatchView batch) {
        rows.append(batch, 0, batch.getRowCount());
    }

    @Nullable Throwable free(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, rows);
        return Misc.freeBestEffort(failure, pipeline);
    }

    /**
     * One reader's access to the copy, which shows a chunk through a batch of its own whose SYMBOL columns read the
     * reader's symbol tables.
     */
    static class Access implements RowAccess {
        private final CopiedRows copy;
        private final SharedOpen.Hold<BatchOpen> hold;
        private final ObjList<SymbolTable> symbols = new ObjList<>();
        private final BatchView view;
        private boolean canReference;
        private long rangeHi;
        private long rangeLo;

        Access(CopiedRows copy) {
            this.copy = copy;
            this.hold = copy.newHold();
            this.view = new BatchView(copy.metadata.getColumnCount());
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            hold.attach(open);
            rangeLo = rangeHi = 0;
            open.then(this::openSymbols);
        }

        @Override
        public boolean canReference() {
            return canReference;
        }

        @Override
        public void checkEnd() {
            copy.checkEnd();
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, view);
            CairoException.rethrowCleanupFailure(copy.unhold(failure));
        }

        @Override
        public boolean extend() {
            return copy.extend();
        }

        @Override
        public long getPhysicalLo() {
            // a chunk's NULL row precedes its rows
            return rangeLo - 1;
        }

        @Override
        public long getRangeHi() {
            return rangeHi;
        }

        @Override
        public long getRangeLo() {
            return rangeLo;
        }

        @Override
        public long getRowCount() {
            return copy.getRowCount();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getQuick(columnIndex);
        }

        @Override
        public boolean hasNullRow() {
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return copy.pipeline.newSymbolTable(columnIndex);
        }

        @Override
        public BatchView position(long row) {
            final int index = BatchRows.chunkIndex(row);
            return show(copy.rows.chunk(index), (long) index * BatchRows.CHUNK_ROW_COUNT, true);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (!hold.isAttached()) {
                return failure;
            }
            failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
            symbols.clear();
            return hold.detach(failure);
        }

        /**
         * Shows the rows of {@code chunk}, a chunk with a NULL row first, as the range from row {@code rangeLo} on.
         */
        final BatchView show(BatchView chunk, long rangeLo, boolean canReference) {
            for (int i = 0, n = chunk.getColumnCount(); i < n; i++) {
                final ColumnView column = view.getColumn(i);
                // the range's first row follows the chunk's NULL row
                column.copyFrom(chunk.getColumn(i), 1);
                column.setSymbolTable(symbols.getQuick(i));
            }
            final int rowCount = chunk.getRowCount() - 1;
            view.setRowCount(rowCount);
            this.rangeLo = rangeLo;
            this.rangeHi = rangeLo + rowCount;
            this.canReference = canReference;
            return view;
        }

        private void openSymbols(BatchOpen open) {
            for (int i = 0, n = copy.metadata.getColumnCount(); i < n; i++) {
                symbols.add(ColumnType.isSymbol(copy.metadata.getColumnType(i)) ? copy.pipeline.newSymbolTable(i) : null);
            }
        }
    }
}
