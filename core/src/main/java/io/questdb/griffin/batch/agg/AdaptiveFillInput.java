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

package io.questdb.griffin.batch.agg;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.EitherInput;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Adaptive {@link SegmentInput} for unkeyed parallel {@code FILL} ({@link FillSpec}): opens its single
 * upstream {@link SegmentRows} once and chooses at open time between:
 * <ul>
 *     <li>Streamed single-driver {@link BatchFill} for small inputs ({@code <= STREAM_ROW_THRESHOLD} rows)
 *         or single-worker runs, skipping {@link KeyedFill} and its 5-round merge;</li>
 *     <li>Parallel {@link RoundsInput} ({@link KeyedFill}) for larger inputs on multi-worker pools.</li>
 * </ul>
 */
final class AdaptiveFillInput extends EitherInput {
    // Small tables (<= 16,384 upstream rows) stream directly through BatchFill on one driver,
    // avoiding KeyedFill and multi-round merge overhead (physical.md M3).
    static final long STREAM_ROW_THRESHOLD = 16_384L;

    private final BatchOpen.Step chooseAndOpenStep = this::chooseAndOpen;
    private final boolean hasExplicitRangeBounds;
    private final long minBucketStep;
    private final RoundsInput parallelInput;
    private final DriverSegment segment;
    private final StreamedFillBranch streamedInput;
    private final SegmentRows upstreamRows;
    private @Nullable PlanAnalysis analysis;
    private boolean isChosen;
    private boolean isSegmentOpen;
    private boolean isStreamed;
    private boolean isUpstreamOpen;

    AdaptiveFillInput(
            DriverSegment segment,
            SegmentRows upstreamRows,
            RoundsInput parallelInput,
            BatchFill streamFill,
            FillSpec spec
    ) {
        this(segment, upstreamRows, parallelInput, new StreamedFillBranch(segment, streamFill), spec);
    }

    private AdaptiveFillInput(
            DriverSegment segment,
            SegmentRows upstreamRows,
            RoundsInput parallelInput,
            StreamedFillBranch streamedInput,
            FillSpec spec
    ) {
        super(parallelInput, streamedInput);
        this.segment = segment;
        this.upstreamRows = upstreamRows;
        this.parallelInput = parallelInput;
        this.streamedInput = streamedInput;
        this.hasExplicitRangeBounds = spec.hasExplicitRangeBounds();
        this.minBucketStep = spec.minBucketStep();
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        isStreamed = false;
        isSegmentOpen = false;
        isUpstreamOpen = true;
        isChosen = false;
        analysis = PlanAnalysis.of(open.getExecutionContext());
        upstreamRows.beginOpen(open);
        open.then(chooseAndOpenStep);
    }

    @Override
    public SegmentInput chosen() {
        return isStreamed ? streamedInput : parallelInput;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, streamedInput);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, parallelInput));
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (analysis != null && isChosen) {
            analysis.addFact(this, "execution", isStreamed ? "streamed on one driver" : "filled in parallel");
        }
        analysis = null;
        isChosen = false;
        if (isSegmentOpen) {
            isSegmentOpen = false;
            isUpstreamOpen = false;
            return isStreamed ? streamedInput.release(failure) : parallelInput.release(failure);
        }
        if (isUpstreamOpen) {
            isUpstreamOpen = false;
            return upstreamRows.release(failure);
        }
        return failure;
    }

    @Override
    protected boolean isChosen() {
        return isChosen;
    }

    private void chooseAndOpen(BatchOpen open) throws SqlException {
        isStreamed = shouldUseStream(open.getExecutionContext());
        isChosen = true;
        isSegmentOpen = true;
        if (isStreamed) {
            streamedInput.beginOpenWithOpenRows(open);
        } else {
            parallelInput.beginOpenWithOpenRows(open);
        }
    }

    private boolean shouldUseStream(SqlExecutionContext ctx) {
        if (!segment.hasActiveWorkers(ctx)) {
            return true;
        }
        final long bound = upstreamRows.rowBound();
        if (bound < 0 || bound > STREAM_ROW_THRESHOLD) {
            return false;
        }
        if (hasExplicitRangeBounds || minBucketStep <= 0) {
            return false;
        }
        final SegmentInput input = upstreamRows.getInput();
        final long minTs = input.getMinTimestamp();
        final long maxTs = input.getMaxTimestamp();
        if (bound == 0 || maxTs == Long.MIN_VALUE || minTs == Long.MAX_VALUE) {
            // Empty input with no explicit FROM..TO produces 0 buckets.
            return true;
        }
        if (minTs == Long.MIN_VALUE || maxTs == Long.MAX_VALUE) {
            // Unknown timestamp span: let KeyedFill decide once it lays the grid.
            return false;
        }
        if (maxTs <= minTs) {
            return true;
        }
        final long span = maxTs - minTs;
        return isSpanWithinStreamBucketCap(span, minBucketStep);
    }

    /**
     * Unsigned overflow-safe check for {@code floor(span / minBucketStep) + 1 <= STREAM_ROW_THRESHOLD}.
     */
    static boolean isSpanWithinStreamBucketCap(long span, long minBucketStep) {
        return minBucketStep > 0
                && Long.compareUnsigned(span, Long.MAX_VALUE) <= 0
                && Long.divideUnsigned(span, minBucketStep) < STREAM_ROW_THRESHOLD;
    }

    private static final class StreamedFillBranch implements SegmentInput {
        private final BatchOpen.Step openFillStep = this::openFill;
        private final DriverSegment segment;
        private final BatchFill streamFill;
        private boolean isClaimed;

        private StreamedFillBranch(DriverSegment segment, BatchFill streamFill) {
            this.segment = segment;
            this.streamFill = streamFill;
        }

        @Override
        public void beginOpen(BatchOpen open) {
            throw new UnsupportedOperationException("AdaptiveFillInput opens upstream rows first");
        }

        void beginOpenWithOpenRows(BatchOpen open) throws SqlException {
            isClaimed = false;
            segment.beginOpenDirectStreamWithOpenRows(open);
            if (streamFill.waitsAtOpen()) {
                open.await(openFillStep);
            } else {
                open.then(openFillStep);
            }
        }

        @Override
        public long calculateSize() {
            return -1;
        }

        @Override
        public boolean canOpenDriversLate() {
            return true;
        }

        @Override
        public void close() {
            // `parallelInput` owns and closes `segment`; this branch owns only `streamFill`.
            Misc.free(streamFill);
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            segment.collectUnbuiltProducedFilters(out);
        }

        @Override
        public int getBusyDriverCount() {
            return segment.getBusyDriverCount();
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return segment.hasUnreadyRuntimeFilter(candidates);
        }

        @Override
        public boolean isSelfContained() {
            return segment.isSelfContained();
        }

        @Override
        public boolean needsPreparation(int phase) {
            return phase == 0;
        }

        @Override
        public DriverSource newDriverSource(int driver) {
            return new Reader();
        }

        @Override
        public int prepare(int phase, SegmentPreparation.Host host) {
            host.useOneDriver();
            host.useOwner();
            return phase;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            isClaimed = false;
            failure = streamFill.release(failure);
            return segment.release(failure);
        }

        @Override
        public long reportedSize() {
            return -1;
        }

        @Override
        public void stop() {
            segment.stop();
        }

        private void openFill(BatchOpen open) throws SqlException {
            streamFill.beginOpen(segment, segment.rowBound(), open);
        }

        private final class Reader implements DriverSource {
            private final BatchView output;
            private final BufferPool pool = new BufferPool();
            private boolean isDone;
            private boolean isFinishing;
            private boolean isInputPending;
            private @Nullable BatchView pendingInput;

            private Reader() {
                this.output = new BatchView(streamFill.getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool);
            }

            @Override
            public void beginOpen(BatchOpen open) {
                final SqlExecutionContext ctx = open.getExecutionContext();
                resetState();
                pool.open(ctx);
                output.open(ctx.getMemoryTracker());
            }

            @Override
            public boolean canClaimAtOnce(int phase) {
                return true;
            }

            @Override
            public boolean claimNext(int phase, int maxRows) {
                if (isClaimed) {
                    return false;
                }
                isClaimed = true;
                return true;
            }

            @Override
            public void close() {
                CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(null, output)));
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return streamFill.getSymbolTable(columnIndex);
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return streamFill.newSymbolTable(columnIndex);
            }

            @Override
            public @Nullable BatchView next() {
                while (!isDone) {
                    output.setRowCount(0);
                    output.setRowError(null);
                    if (isFinishing) {
                        final BatchOperator.Progress progress = streamFill.finish(output);
                        if (progress != BatchOperator.Progress.HAVE_MORE_OUTPUT) {
                            isDone = true;
                            if (output.getRowCount() == 0) {
                                return null;
                            }
                        }
                        if (output.getRowCount() > 0) {
                            return output;
                        }
                        continue;
                    }
                    if (!isInputPending) {
                        pendingInput = segment.next();
                        if (pendingInput == null) {
                            isFinishing = true;
                            continue;
                        }
                        if (pendingInput.getRowError() != null) {
                            output.setRowError(pendingInput.getRowError());
                            output.setRowCount(0);
                            pendingInput = null;
                            return output;
                        }
                        if (pendingInput.getRowCount() == 0) {
                            pendingInput = null;
                            continue;
                        }
                    }
                    final BatchOperator.Progress progress = streamFill.execute(pendingInput, output);
                    if (progress == BatchOperator.Progress.FINISHED) {
                        isDone = true;
                        isInputPending = false;
                        pendingInput = null;
                        return output.getRowCount() > 0 ? output : null;
                    }
                    isInputPending = progress == BatchOperator.Progress.HAVE_MORE_OUTPUT;
                    if (!isInputPending) {
                        pendingInput = null;
                    }
                    if (output.getRowCount() > 0) {
                        return output;
                    }
                }
                return null;
            }

            @Override
            public void openMorsel(int ordinal) {
                resetState();
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                resetState();
                return pool.release(output.release(failure));
            }

            private void resetState() {
                isDone = false;
                isFinishing = false;
                isInputPending = false;
                pendingInput = null;
            }
        }
    }
}
