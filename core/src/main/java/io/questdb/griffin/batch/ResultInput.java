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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Shared {@link SegmentInput} base for blocking operators whose upstream {@link DriverSegment}
 * pushes all rows into a {@link PipelineSink} during {@link #prepare}, after which each downstream
 * driver claims and reads output parts one at a time. Owns {@link #segment}.
 */
public abstract class ResultInput implements SegmentInput {
    public final DriverSegment segment;
    private final BatchOpen.Step deliverLocallyStep = this::deliverLocally;
    private final BatchOpen.Step openAndDeliverStep = this::openAndDeliver;
    private final BatchOpen.Step openResultStep = this::openResult;
    private boolean isPrepared;
    private int nextPart;
    private volatile int partCount;

    public ResultInput(DriverSegment segment) {
        this.segment = segment;
    }

    @Override
    public final void beginOpen(BatchOpen open) throws SqlException {
        beginOpenSegment(open, false);
    }

    public final void beginOpenWithOpenRows(BatchOpen open) throws SqlException {
        beginOpenSegment(open, true);
    }

    private void beginOpenSegment(BatchOpen open, boolean isRowsOpen) throws SqlException {
        synchronized (this) {
            isPrepared = false;
            partCount = 0;
        }
        nextPart = 0;
        onBeginOpen(open);
        if (isRowsOpen) {
            segment.beginOpenWithOpenRows(open);
        } else {
            segment.beginOpen(open);
        }
        if (waitsAtOpen()) {
            open.await(openResultStep);
            open.then(deliverLocallyStep);
        } else {
            open.then(openAndDeliverStep);
        }
    }

    @Override
    public long calculateSize() {
        return -1;
    }

    @Override
    public final boolean canOverlap() {
        return true;
    }

    @Override
    public final void close() {
        Throwable failure = release(null);
        failure = closeBeforeSegment(failure);
        failure = Misc.freeBestEffort(failure, segment);
        CairoException.rethrowCleanupFailure(closeResult(failure));
    }

    @Override
    public final void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        segment.collectUnbuiltProducedFilters(out);
    }

    @Override
    public final int getBusyDriverCount() {
        return segment.getBusyDriverCount();
    }

    @Override
    public final boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return segment.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public final boolean isSelfContained() {
        return segment.isSelfContained();
    }

    @Override
    public final boolean needsPreparation(int phase) {
        return true;
    }

    @Override
    public final int prepare(int phase, SegmentPreparation.Host host) {
        if (prepareSegment(host)) {
            final BatchView batch = segment.next();
            assert batch == null : "a blocking input emitted a batch";
        }
        final int parts = finishPrepareOnce();
        if (parts == 0) {
            return phase + 1;
        }
        if (parts == 1) {
            host.useOwner();
        }
        return phase;
    }

    /**
     * Whether the last finishing driver of {@link #segment} may finalize {@link #finishPrepare()}
     * and directly launch the downstream segment without waiting for the owner fiber.
     */
    public boolean supportsDirectHandoff() {
        return true;
    }

    final boolean finishForDirectHandoff() {
        return finishPrepareOnce() > 1;
    }

    private synchronized int finishPrepareOnce() {
        if (!isPrepared) {
            try {
                partCount = finishPrepare();
            } finally {
                isPrepared = true;
            }
        }
        return partCount;
    }

    @Override
    public final @Nullable Throwable release(@Nullable Throwable failure) {
        failure = beforeSegmentRelease(failure);
        // Stop upstream segment drivers first so they cannot push while result state releases.
        return releaseResult(segment.release(failure));
    }

    @Override
    public long reportedSize() {
        return -1;
    }

    @Override
    public final void stop() {
        segment.stop();
    }

    public @Nullable Throwable beforeSegmentRelease(@Nullable Throwable failure) {
        return failure;
    }

    public @Nullable Throwable closeBeforeSegment(@Nullable Throwable failure) {
        return failure;
    }

    public abstract @Nullable Throwable closeResult(@Nullable Throwable failure);

    public abstract int finishPrepare();

    public void onBeginOpen(BatchOpen open) {
    }

    public abstract void openResult(BatchOpen open) throws SqlException;

    /**
     * Runs before draining {@link #segment} in {@link #prepare}. Returns whether {@code segment.next()}
     * must run to compute the result.
     */
    public boolean prepareSegment(SegmentPreparation.Host host) {
        return true;
    }

    public abstract @Nullable Throwable releaseResult(@Nullable Throwable failure);

    public abstract PipelineSink sink();

    public boolean waitsAtOpen() {
        return false;
    }

    private void deliverLocally(BatchOpen ignored) {
        segment.deliverLocally(sink());
    }

    private void openAndDeliver(BatchOpen open) throws SqlException {
        openResult(open);
        segment.deliverLocally(sink());
    }

    /**
     * Per-driver source that claims output parts and reads each part in batches into a pooled {@link BatchView}.
     */
    public abstract class Reader implements DriverSource {
        // Buffers of emitted batches, retained by downstream batches that outlive the reader.
        private final BufferPool pool = new BufferPool();
        private final BatchView output;
        private boolean hasMore;
        private int part;

        public Reader(int columnCount) {
            this.output = new BatchView(columnCount, BatchRuntime.BATCH_ROW_COUNT, pool);
        }

        @Override
        public final void beginOpen(BatchOpen open) {
            final SqlExecutionContext executionContext = open.getExecutionContext();
            hasMore = false;
            pool.open(executionContext);
            output.open(executionContext.getMemoryTracker());
            openReader(open);
        }

        @Override
        public final boolean canClaimAtOnce(int phase) {
            return true;
        }

        @Override
        public final boolean claimNext(int phase, int maxRows) {
            if (nextPart == partCount) {
                return false;
            }
            part = nextPart++;
            return true;
        }

        @Override
        public final void close() {
            hasMore = false;
            CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(releaseReader(null), output)));
        }

        @Override
        public final @Nullable BatchView next() {
            if (!hasMore) {
                return null;
            }
            hasMore = readNext(output);
            return output.getRowCount() > 0 || hasMore ? output : null;
        }

        @Override
        public final void openMorsel(int ordinal) {
            beginPart(part);
            hasMore = true;
        }

        @Override
        public final @Nullable Throwable release(@Nullable Throwable failure) {
            hasMore = false;
            return pool.release(output.release(releaseReader(failure)));
        }

        public abstract void beginPart(int part);

        public int getPart() {
            return part;
        }

        public abstract void openReader(BatchOpen open);

        public abstract boolean readNext(BatchView output);

        public abstract @Nullable Throwable releaseReader(@Nullable Throwable failure);
    }
}
