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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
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
import io.questdb.griffin.batch.PipelineSource;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Adaptive {@link SegmentInput} for unpartitioned, non-LIMIT streamable window steps: opens its single upstream
 * {@link SegmentRows} once and chooses at open time between:
 * <ul>
 *     <li>Streamed mode ({@link WindowStream}): zero materialization overhead for small tables, single-worker runs,
 *         unbounded sources, or tight {@link MemoryTracker} budgets;</li>
 *     <li>Parallel stored mode ({@link WindowInput}): 3-stage all-core parallel window evaluation once input size
 *         exceeds the crossover threshold with safe memory headroom.</li>
 * </ul>
 */
final class AdaptiveWindowInput extends EitherInput {
    /**
     * Crossover threshold for heavy unpartitioned window calls (sliding ROWS/RANGE, IGNORE NULLS,
     * stats/EMA/DECIMAL): 4 * PART_ROW_COUNT (262,144 rows).
     */
    static final long PARALLEL_THRESHOLD = 4L * NativeWindow.PART_ROW_COUNT;
    /**
     * Lower crossover threshold for partitioned sliding frames under unordered consumers (such as outer
     * aggregates), where sorting by partition improves cache locality once input exceeds a few batches.
     */
    static final long PARTITIONED_SLIDING_PARALLEL_THRESHOLD = 8_192L;
    // Extra per-row overhead for partition hash/sort/radix scatter metadata in StoredWindow when partitioned.
    private static final long PARTITIONED_STORED_EXTRA_BYTES_PER_ROW = 64L;
    // Additional per-row overhead for partitioned sliding windows (ring/deque/frame evaluation state).
    private static final long PARTITIONED_SLIDING_STORED_EXTRA_BYTES_PER_ROW = 32L;

    private final BatchOpen.Step chooseAndOpenStep = this::chooseAndOpen;
    private final boolean isUnorderedSliding;
    private final DriverSegment segment;
    private final WindowStep step;
    private final WindowInput storedInput;
    private final StreamedWindow streamed;
    private final StreamedBranch streamedInput;
    private final SegmentRows upstreamRows;
    private int activeDrivers;
    private @Nullable PlanAnalysis analysis;
    private boolean isChosen;
    private boolean isSegmentOpen;
    private boolean isStored;
    private boolean isUpstreamOpen;

    AdaptiveWindowInput(
            DriverSegment segment,
            SegmentRows upstreamRows,
            WindowStep step,
            StoredWindow stored,
            StreamedWindow streamed,
            ObjList<WindowStream> streams,
            boolean isUnorderedSliding
    ) {
        this(segment, upstreamRows, step, new WindowInput(segment, step, stored), new StreamedBranch(segment, upstreamRows, step, streamed, streams), streamed, isUnorderedSliding);
    }

    private AdaptiveWindowInput(
            DriverSegment segment,
            SegmentRows upstreamRows,
            WindowStep step,
            WindowInput storedInput,
            StreamedBranch streamedInput,
            StreamedWindow streamed,
            boolean isUnorderedSliding
    ) {
        super(storedInput, streamedInput);
        this.segment = segment;
        this.upstreamRows = upstreamRows;
        this.step = step;
        this.storedInput = storedInput;
        this.streamedInput = streamedInput;
        this.streamed = streamed;
        this.isUnorderedSliding = isUnorderedSliding;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        isStored = false;
        isSegmentOpen = false;
        isUpstreamOpen = true;
        activeDrivers = segment.getDriverCount();
        isChosen = false;
        analysis = PlanAnalysis.of(open.getExecutionContext());
        upstreamRows.beginOpen(open);
        open.then(chooseAndOpenStep);
    }

    @Override
    public SegmentInput chosen() {
        return isStored ? storedInput : streamedInput;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, streamedInput);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, storedInput));
    }

    @Override
    public boolean isScanned() {
        return upstreamRows.getInput().isScanned();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (analysis != null) {
            if (isStored) {
                analysis.note(this, "computed in parallel over all rows");
            } else if (activeDrivers > 1) {
                analysis.note(this, "computed one part of its input at a time");
            }
        }
        analysis = null;
        isChosen = false;
        if (isSegmentOpen) {
            isSegmentOpen = false;
            isUpstreamOpen = false;
            return storedInput.release(failure);
        }
        if (isUpstreamOpen) {
            isUpstreamOpen = false;
            return streamedInput.release(failure);
        }
        return failure;
    }

    @Override
    public void setDriverCount(int driverCount) {
        activeDrivers = driverCount;
        streamed.setDriverCount(driverCount);
        if (isStored) {
            storedInput.setDriverCount(driverCount);
        } else {
            upstreamRows.setDriverCount(driverCount);
        }
    }

    @Override
    protected boolean isChosen() {
        return isChosen;
    }

    private void chooseAndOpen(BatchOpen open) throws SqlException {
        isStored = shouldUseStored(open.getExecutionContext());
        isChosen = true;
        if (isStored) {
            isSegmentOpen = true;
            storedInput.beginOpenWithOpenRows(open);
        }
    }

    private boolean shouldUseStored(SqlExecutionContext ctx) {
        if (!segment.hasActiveWorkers(ctx)) {
            return false;
        }
        final long hookThreshold = ctx.getCairoEngine().getBatchTestHooks().getUnpartitionedWindowParallelRows();
        final long defaultThreshold = isUnorderedSliding && !step.isUnpartitioned()
                ? PARTITIONED_SLIDING_PARALLEL_THRESHOLD
                : PARALLEL_THRESHOLD;
        final long threshold = hookThreshold > 0 ? hookThreshold : defaultThreshold;

        final long reported = upstreamRows.reportedSize();
        final long bound = upstreamRows.rowBound();
        if (reported >= 0) {
            if (reported < threshold) {
                return false;
            }
        } else if (bound >= 0) {
            final long filteredThreshold = threshold > Long.MAX_VALUE / 4 ? Long.MAX_VALUE : 4L * threshold;
            if (bound < filteredThreshold) {
                return false;
            }
        } else {
            return false;
        }

        final MemoryTracker tracker = ctx.getMemoryTracker();
        final long maxAllowed;
        if (tracker != null && tracker.hasLimit()) {
            maxAllowed = Math.max(0L, tracker.getAvailableBytes()) / 4;
        } else {
            final long rssLimit = Unsafe.getRssMemLimit();
            maxAllowed = rssLimit > 0 ? Math.max(0L, rssLimit - Unsafe.getRssMemUsed()) / 4 : Long.MAX_VALUE;
        }
        if (maxAllowed < Long.MAX_VALUE) {
            final long worstRows = reported >= 0 ? reported : bound;
            boolean canShareNativePages = segment.retainsNativePages();
            if (canShareNativePages) {
                if (upstreamRows.getInput().getScan() instanceof TableScan tableScan
                        && tableScan.getPageFrameCursor() instanceof TablePageFrameCursor cursor) {
                    final TableReader reader = cursor.getTableReader();
                    canShareNativePages = reader != null && !reader.hasParquetPartitions();
                } else {
                    canShareNativePages = false;
                }
            }
            long bytesPerRow = step.estimateStoredBytesPerRow(canShareNativePages);
            if (bytesPerRow > 0 && !step.isUnpartitioned()) {
                bytesPerRow += PARTITIONED_STORED_EXTRA_BYTES_PER_ROW;
                if (isUnorderedSliding) {
                    bytesPerRow += PARTITIONED_SLIDING_STORED_EXTRA_BYTES_PER_ROW;
                }
            }
            if (bytesPerRow <= 0 || worstRows > maxAllowed / bytesPerRow) {
                return false;
            }
        }
        return true;
    }

    private static final class StreamedBranch extends EitherInput.Rows {
        private final DriverSegment segment;
        private final WindowStep step;
        private final StreamedWindow streamed;
        private final ObjList<WindowStream> streams;
        private final UpstreamHost upstreamHost;

        private StreamedBranch(
                DriverSegment segment,
                SegmentRows upstreamRows,
                WindowStep step,
                StreamedWindow streamed,
                ObjList<WindowStream> streams
        ) {
            super(upstreamRows);
            this.segment = segment;
            this.step = step;
            this.streamed = streamed;
            this.streams = streams;
            this.upstreamHost = new UpstreamHost(upstreamRows);
        }

        @Override
        public boolean applyRuntimeFilters() {
            return true;
        }

        @Override
        public boolean canOpenDriversLate() {
            return true;
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeObjListBestEffort(null, streams);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, streamed));
        }

        @Override
        public boolean hasRuntimeFilters() {
            return false;
        }

        @Override
        public DriverSource newDriverSource(int driver) {
            return new StreamedReader(driver);
        }

        @Override
        public int prepare(int phase, SegmentPreparation.Host host) {
            return upstreamHost.prepare(phase, host);
        }

        @Override
        public boolean retainsNativePages() {
            return false;
        }

        private final class StreamedReader extends PipelineSource {
            private final AsyncQueryErrorState deferredError = new AsyncQueryErrorState();
            private final BatchOpen.Step openStreamStep = this::openStream;
            private final BatchView output;
            private final BufferPool pool = new BufferPool();
            private final WindowStream stream;
            private boolean hasDeferredError;
            private boolean isEndingMorsel;
            private boolean isMorselDone;
            private @Nullable AsyncQueryErrorState pendingError;
            private @Nullable BatchView pendingInput;

            private StreamedReader(int driver) {
                this.pipeline = segment.getDriver(driver).getPipeline();
                this.stream = streams.getQuick(driver);
                this.output = new BatchView(step.getMetadata().getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool);
            }

            @Override
            public void beginOpen(BatchOpen open) throws SqlException {
                super.beginOpen(open);
                final SqlExecutionContext ctx = open.getExecutionContext();
                resetMorselState();
                pool.open(ctx);
                output.open(ctx.getMemoryTracker());
                pipeline.serveNormalBatches();
                pipeline.beginOpen(open);
                open.then(openStreamStep);
            }

            @Override
            public boolean canClaimAtOnce(int phase) {
                return pipeline.canClaimAtOnce(phase);
            }

            @Override
            public boolean claimNext(int phase, int maxRows) {
                return pipeline.claim(phase, maxRows);
            }

            @Override
            public void close() {
                // `segment` owns `pipeline` and `StreamedBranch` owns `stream`.
                CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(null, output)));
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return stream.getSymbolTable(columnIndex);
            }

            @Override
            public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
                resetMorselState();
                return pipeline.leaveMorsel(stream.leaveMorsel(failure));
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return stream.newSymbolTable(columnIndex);
            }

            @Override
            public @Nullable BatchView next() {
                if (isMorselDone) {
                    return null;
                }
                if (pendingInput == null && pendingError == null && !hasDeferredError && !isEndingMorsel) {
                    BatchView in = null;
                    try {
                        in = pipeline.next(demand, enoughRows);
                    } catch (QueryPendingException pending) {
                        throw pending;
                    } catch (RuntimeException e) {
                        if (!BatchOperator.isRowError(e) || DriverSegment.isDefect(e)) {
                            throw e;
                        }
                        deferredError.clear();
                        deferredError.setError(e);
                        hasDeferredError = true;
                    }
                    if (!hasDeferredError) {
                        if (in == null) {
                            isEndingMorsel = true;
                        } else if (in.getRowError() != null) {
                            pendingError = in.getRowError();
                        } else if (in.getRowCount() == 0) {
                            output.setRowCount(0);
                            output.setRowError(null);
                            return output;
                        } else {
                            pendingInput = in;
                        }
                    }
                }
                output.setRowCount(0);
                output.setRowError(null);
                if (pendingInput != null) {
                    final BatchOperator.Progress progress = stream.execute(pendingInput, output);
                    if (progress != BatchOperator.Progress.HAVE_MORE_OUTPUT) {
                        pendingInput = null;
                    }
                    return output;
                }
                if (pendingError != null || hasDeferredError) {
                    final BatchOperator.Progress progress = stream.drainBeforeError(output);
                    if (progress == BatchOperator.Progress.HAVE_MORE_OUTPUT || output.getRowCount() > 0) {
                        return output;
                    }
                    isMorselDone = true;
                    if (pendingError != null) {
                        output.setRowError(pendingError);
                        pendingError = null;
                        return output;
                    }
                    hasDeferredError = false;
                    try {
                        deferredError.throwError();
                    } finally {
                        deferredError.clear();
                    }
                }
                final BatchOperator.Progress progress = stream.endMorsel(output);
                if (progress != BatchOperator.Progress.HAVE_MORE_OUTPUT) {
                    isMorselDone = true;
                    if (output.getRowCount() == 0) {
                        return null;
                    }
                }
                return output;
            }

            @Override
            public void openMorsel(int ordinal) {
                pipeline.openMorsel(ordinal);
                stream.openMorsel(ordinal);
                resetMorselState();
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                resetMorselState();
                failure = stream.release(failure);
                failure = pipeline.release(failure);
                return pool.release(output.release(failure));
            }

            @Override
            public void rewindFilter() {
                pipeline.getSource().rewindFilter();
            }

            @Override
            public void serveLongBatches() {
                // WindowStream bounds input batch sizes and never switches the upstream pipeline to long batches.
            }

            @Override
            public void serveNormalBatches() {
                // Upstream pipeline stays on normal batches for WindowStream, see beginOpen().
            }

            @Override
            public void setBatchRows(int rows) {
                pipeline.getSource().setBatchRows(rows);
            }

            private void openStream(BatchOpen open) throws SqlException {
                stream.beginOpen(pipeline, rows.reportedSize(), open);
            }

            private void resetMorselState() {
                pendingInput = null;
                pendingError = null;
                hasDeferredError = false;
                deferredError.clear();
                isEndingMorsel = false;
                isMorselDone = false;
            }
        }
    }

    private static final class UpstreamHost implements SegmentPreparation.Host {
        private final SegmentRows upstreamRows;
        private @Nullable SegmentPreparation.Host delegate;

        private UpstreamHost(SegmentRows upstreamRows) {
            this.upstreamRows = upstreamRows;
        }

        @Override
        public boolean canPrepareAhead() {
            assert delegate != null;
            return delegate.canPrepareAhead();
        }

        @Override
        public int getActiveDriverCount() {
            assert delegate != null;
            return delegate.getActiveDriverCount();
        }

        @Override
        public long getDriverMaxTimestamp() {
            return upstreamRows.getInput().getMaxTimestamp();
        }

        @Override
        public @Nullable MorselScan getDriverScan() {
            return upstreamRows.getInput().getScan();
        }

        @Override
        public void useOneDriver() {
            assert delegate != null;
            delegate.useOneDriver();
        }

        @Override
        public void useOwner() {
            assert delegate != null;
            delegate.useOwner();
        }

        private int prepare(int phase, SegmentPreparation.Host host) {
            delegate = host;
            try {
                return upstreamRows.prepare(phase, this);
            } finally {
                delegate = null;
            }
        }
    }
}
