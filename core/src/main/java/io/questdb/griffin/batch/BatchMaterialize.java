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
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * The rows of a plan that several consumers of an execution read, which the execution computes once: its readers
 * share owned column chunks, and the producer stays open for their SYMBOL dictionaries. The readers own the result,
 * which the last one to close frees, see {@link SharedResultDescriptor}.
 */
final class BatchMaterialize {
    private final Consumer<BatchView> appendRows;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private BatchPipeline producer;
    private BatchRows rows;
    private boolean isDrained;
    private int openCount;
    private int readerCount;
    private int unfinishedReaders;

    /**
     * Takes {@code producer}, whose rows {@code rows} keeps.
     */
    BatchMaterialize(BatchPipeline producer, BatchRows rows) {
        this.producer = producer;
        this.rows = rows;
        appendRows = rows::append;
    }

    /**
     * A reader of the columns at {@code columnIndexes}, which owns the result with the other readers.
     */
    BatchSource newReader(IntList columnIndexes) {
        final Reader reader = new Reader(columnIndexes);
        readerCount++;
        return reader;
    }

    private @Nullable Throwable close(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, rows);
        rows = null;
        failure = Misc.freeBestEffort(failure, producer);
        producer = null;
        return failure;
    }

    private void materialize() {
        if (error.hasError()) {
            error.throwError();
        }
        try {
            producer.drain(appendRows);
            isDrained = true;
        } catch (QueryPendingException pending) {
            throw pending;
        } catch (RuntimeException e) {
            error.setError(e);
            throw e;
        }
    }

    private void beginOpen(BatchOpen open) throws SqlException {
        if (openCount++ == 0) {
            unfinishedReaders = readerCount;
            try {
                producer.beginOpen(open);
                rows.open(open.getExecutionContext().getMemoryTracker());
                error.clear();
                isDrained = false;
            } catch (Throwable th) {
                release(th);
                throw th;
            }
        }
    }

    private @Nullable Throwable release(@Nullable Throwable failure) {
        if (--openCount == 0) {
            if (unfinishedReaders > 0) {
                failure = rows.release(failure);
            }
            failure = producer.release(failure);
        }
        return failure;
    }

    private final class Reader implements BatchSource {
        private final IntList columnIndexes;
        private int chunk;
        private boolean finished;
        private boolean isOpen;
        private BatchView view;

        Reader(IntList columnIndexes) {
            this.columnIndexes = columnIndexes;
            this.view = new BatchView(columnIndexes.size());
        }

        @Override
        public void close() {
            if (view != null) {
                Throwable failure = release(null);
                failure = Misc.freeBestEffort(failure, view);
                view = null;
                if (--readerCount == 0) {
                    failure = BatchMaterialize.this.close(failure);
                }
                CairoException.rethrowCleanupFailure(failure);
            }
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return producer.getSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return producer.newSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public @Nullable BatchView next() {
            if (finished) {
                return null;
            }
            if (!isDrained) {
                materialize();
            }
            if (chunk == rows.chunkCount()) {
                finishRead();
                return null;
            }
            final BatchView source = rows.chunk(chunk++);
            for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                view.getColumn(i).copyFrom(source.getColumn(columnIndexes.getQuick(i)));
            }
            view.passRows(source);
            return view;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            BatchMaterialize.this.beginOpen(open);
            isOpen = true;
            finished = false;
            chunk = 0;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (isOpen) {
                isOpen = false;
                return BatchMaterialize.this.release(finish(failure));
            }
            return failure;
        }

        @Override
        public void stop() {
            if (isOpen && chunk == 0) {
                finishRead();
            }
        }

        @Override
        public void finishRead() {
            if (isOpen) {
                CairoException.rethrowCleanupFailure(finish(null));
            }
        }

        private @Nullable Throwable finish(@Nullable Throwable failure) {
            if (!finished) {
                finished = true;
                if (--unfinishedReaders == 0) {
                    return rows.release(failure);
                }
            }
            return failure;
        }
    }
}
