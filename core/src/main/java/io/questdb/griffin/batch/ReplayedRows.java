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
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The copy of a pipeline that returns the same rows each time it executes on the snapshot of the execution, which keeps
 * every row the memory of the query holds while it leaves the room the query keeps for what the rest of it takes without
 * asking, the batches of the drivers that start once the copy is complete included, see
 * {@link QueryBudget#hasGrowthRoom()}: the copy holds what it keeps until the execution ends, so it grows no further.
 * Once the copy cannot hold the next chunk, it counts the rest of the rows, and a reader reads them again by range from
 * an execution of the pipeline of its own, from the first row once it reads back. The replay moves state the readers
 * share, so once the copy replays, one reader at a time reads it, see {@link #isOneReader()}, and batches cannot
 * reference a replayed range.
 */
final class ReplayedRows extends CopiedRows {
    private final BatchRows replayRows;
    private SqlExecutionCircuitBreaker breaker;
    // the budget of the query under a memory limit, or null
    private @Nullable QueryBudget budget;
    private long count;
    private BatchView replayBatch;
    private long replayBatchHi;
    private long replayBatchLo;
    private SqlExecutionContext replayContext;
    private boolean replays;

    /**
     * Takes {@code pipeline}.
     */
    ReplayedRows(BatchPipeline pipeline, RecordMetadata metadata) throws SqlException {
        super(pipeline, metadata);
        try {
            this.replayRows = new BatchRows(metadata, true);
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
    }

    @Override
    long getRowCount() {
        return count;
    }

    @Override
    boolean isOneReader() {
        return replays;
    }

    @Override
    RowAccess newAccess() {
        return new Access(this);
    }

    @Override
    void openRows(BatchOpen open) throws SqlException {
        super.openRows(open);
        final SqlExecutionContext context = open.getExecutionContext();
        final MemoryTracker tracker = context.getMemoryTracker();
        replayRows.open(tracker);
        breaker = context.getCircuitBreaker();
        replayContext = context;
        replays = false;
        count = 0;
        // the first replayed range executes the pipeline again
        replayBatchLo = Long.MAX_VALUE;
        budget = tracker != null && tracker.hasLimit() ? tracker.getBudget() : null;
    }

    @Override
    @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        breaker = null;
        budget = null;
        replayBatch = null;
        replayContext = null;
        count = 0;
        failure = replayRows.release(failure);
        return super.releaseRows(failure);
    }

    @Override
    void append(BatchView batch) {
        if (replays) {
            count += batch.getRowCount();
            return;
        }
        final long start = rows.size();
        try {
            rows.append(batch, 0, batch.getRowCount());
        } finally {
            count += rows.size() - start;
        }
        while (budget != null && rows.chunkCount() > 0 && !budget.hasGrowthRoom()) {
            replays = true;
            rows.discardLastChunk();
            MemoryTracker.publishResourceMemoryCurrentThread();
        }
    }

    @Override
    @Nullable Throwable free(@Nullable Throwable failure) {
        return super.free(Misc.freeBestEffort(failure, replayRows));
    }

    /**
     * The chunk of the replayed rows from {@code row} on, which a reader reads past the rows the copy keeps: as many as
     * a chunk holds, of one batch of the pipeline's execution.
     */
    private BatchView replayAt(long row) {
        if (row < replayBatchLo) {
            CairoException.rethrowCleanupFailure(pipeline.release(null));
            try {
                BatchOpen.openInPlace(pipeline, replayContext);
            } catch (SqlException e) {
                throw CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
            }
            replayBatch = null;
            replayBatchLo = replayBatchHi = 0;
        }
        while (row >= replayBatchHi) {
            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            replayBatch = pipeline.next();
            if (replayBatch == null) {
                throw CairoException.critical(0).put("block join input changed during replay");
            }
            replayBatchLo = replayBatchHi;
            replayBatchHi += replayBatch.getRowCount();
        }
        final int lo = (int) (row - replayBatchLo);
        final int n = (int) Math.min(Math.min(BatchRows.CHUNK_ROW_COUNT, replayBatch.getRowCount() - lo), count - row);
        replayRows.clear();
        replayRows.append(replayBatch, lo, lo + n);
        return replayRows.chunk(0);
    }

    /**
     * One reader's access to the copy, which reads the kept rows as a copy's access does and the others replayed.
     */
    private static final class Access extends CopiedRows.Access {
        private final ReplayedRows copy;

        private Access(ReplayedRows copy) {
            super(copy);
            this.copy = copy;
        }

        @Override
        public BatchView position(long row) {
            if (row < copy.rows.size()) {
                return super.position(row);
            }
            assert copy.replays;
            return show(copy.replayAt(row), row, false);
        }
    }
}
