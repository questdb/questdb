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
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The batches of one serial input, which the drivers of a segment share as lanes: a lane claims the next batch of the
 * input while it holds the claim of the segment's scheduler, see {@link MorselScheduler#claim}, so the lanes read the
 * input one at a time, and its driver runs the segment's operators over that batch, its morsel. A lane keeps the batch
 * it claimed, copied into buffers of its own when the input's columns cannot be retained, until its next claim. A value
 * a copy fails to read fails the next claim of any lane, after the rows before it. The input owns the serial input.
 */
final class FanOutInput implements SegmentInput {
    private final int columns;
    private final BatchCopier copier;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final BatchSource input;
    private final IntList symbolColumns = new IntList();

    FanOutInput(BatchSource input, RecordMetadata metadata, int @Nullable [] readColumns) throws SqlException {
        this.input = input;
        columns = metadata.getColumnCount();
        copier = BatchCopier.forExecution(metadata, readColumns);
        for (int i = 0; i < columns; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                symbolColumns.add(i);
            }
        }
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        error.clear();
        input.beginOpen(open);
    }

    @Override
    public long calculateSize() {
        return input.calculateSize();
    }

    @Override
    public void close() {
        Misc.free(input);
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Lane();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return input.release(failure);
    }

    @Override
    public void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
        input.collectUnbuiltProducedFilters(out);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return input.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return input.preDynamicFilterReportedSize();
    }

    @Override
    public long reportedSize() {
        return input.reportedSize();
    }

    @Override
    public long rowBound() {
        return input.rowBound();
    }

    @Override
    public void stop() {
        input.stop();
    }

    /**
     * A lane: the source of one driver, whose morsel is the batch of the input it claimed last. The batch exists before
     * the driver produces from it, so the lane takes no admission and decodes nothing.
     */
    private final class Lane implements DriverSource {
        // the buffers of the copies the lane hands to its driver, which the batches its driver keeps hold
        private final BufferPool pool = new BufferPool();
        private final BatchView copied = new BatchView(columns, 1, pool);
        private final BatchLease lease = new BatchLease(null, columns);
        private final SegmentSymbols symbols = new SegmentSymbols(input, false);
        private boolean ready;

        /**
         * Claims the next batch of the input, as many rows as it has.
         */
        @Override
        public boolean claimNext(int phase, int maxRows) {
            CairoException.rethrowCleanupFailure(lease.releaseOwners(null));
            if (error.hasError()) {
                error.throwError();
            }
            final BatchView batch = input.next();
            if (batch == null) {
                return false;
            }
            if (batch.canRetainColumns()) {
                lease.accept(batch);
            } else {
                copier.clear(copied);
                try {
                    copier.append(batch, 0, batch.getRowCount(), copied);
                } catch (RuntimeException failure) {
                    BatchOperator.deferRowError(error, copied.getRowCount(), failure);
                }
                lease.accept(copied);
            }
            symbols.apply(lease.getView(), symbolColumns);
            ready = true;
            return true;
        }

        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(Misc.freeBestEffort(symbols.release(null), lease), copied);
            CairoException.rethrowCleanupFailure(pool.release(failure));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return symbols.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            if (!ready) {
                return null;
            }
            ready = false;
            return lease.getView();
        }

        @Override
        public void beginOpen(BatchOpen batchOpen) {
            final SqlExecutionContext context = batchOpen.getExecutionContext();
            ready = false;
            pool.open(context);
            copied.open(context.getMemoryTracker());
            symbols.open(symbolColumns);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            ready = false;
            failure = symbols.release(failure);
            failure = lease.releaseOwners(failure);
            return pool.release(copied.release(failure));
        }
    }
}
