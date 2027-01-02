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
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Direct, single-worker filter and projection over the WAL pages borrowed by this opening.
 */
public final class LiveViewWalInput implements QuietCloseable {
    private final boolean filters;
    private final BatchPipeline pipeline;
    private final int projectedTimestampIndex;
    private boolean retainFixedColumns;
    private LiveViewWalScan scan;
    private MemoryTracker tracker;

    /**
     * The input of {@code operators}, which the pipeline borrows from their owner, see {@link LiveViewInputProjection},
     * starting with a filter with {@code filters}, whose rows carry the designated timestamp at
     * {@code projectedTimestampIndex}.
     */
    LiveViewWalInput(ObjList<BatchOperator> operators, boolean filters, int projectedTimestampIndex) {
        this.filters = filters;
        this.projectedTimestampIndex = projectedTimestampIndex;
        pipeline = new BatchPipeline(new BatchSource() {
            @Override
            public void close() {
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return scan.walSymbols().getSymbolTable(columnIndex);
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return scan.walSymbols().newSymbolTable(columnIndex);
            }

            @Override
            public @Nullable BatchView next() {
                return scan.nextWalBatch();
            }

            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }
        }, operators, 0);
    }

    @Override
    public void close() {
        scan = null;
        pipeline.close();
    }

    void bind(LiveViewWalScan scan, SqlExecutionContext context) throws SqlException {
        assert this.scan == null;
        this.scan = scan;
        openPipeline(context);
    }

    private void openPipeline(SqlExecutionContext context) throws SqlException {
        final MemoryTracker nextTracker = context.getMemoryTracker();
        final boolean nextRetain = context.getCairoEngine().getConfiguration().getLiveViewRefreshMemoryLimitBytes() == 0
                && (nextTracker == null || !nextTracker.hasLimit());
        if (tracker != nextTracker) {
            pipeline.releaseOutputBuffers();
            tracker = nextTracker;
        }
        if (retainFixedColumns && !nextRetain) {
            CairoException.rethrowCleanupFailure(pipeline.release(null, false));
            pipeline.releaseOutputBuffers();
        }
        retainFixedColumns = nextRetain;
        final BatchOpen open = scan.walOpen(context);
        pipeline.beginOpen(open);
        assert !open.isPending();
    }

    boolean hasFilter() {
        return filters;
    }

    BatchPipeline getPipeline() {
        return pipeline;
    }

    int getProjectedTimestampIndex() {
        return projectedTimestampIndex;
    }

    void rewind(SqlExecutionContext context) throws SqlException {
        CairoException.rethrowCleanupFailure(pipeline.release(null, retainFixedColumns));
        openPipeline(context);
    }

    public void release() {
        scan = null;
        CairoException.rethrowCleanupFailure(pipeline.release(null, retainFixedColumns));
    }

    /**
     * Reuses fixed-column scratch between WAL input blocks processed by the same operator.
     */
    public interface ScratchRetaining {
        public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch);
    }
}
