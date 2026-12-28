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

import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.DriverPipeline;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Adaptive {@link SegmentInput} for unpartitioned, non-LIMIT streamable window steps: opens its single upstream
 * {@link SegmentRows} once and chooses at open time between:
 * <ul>
 *     <li>Streamed mode ({@link WindowStream}): zero materialization overhead for small tables, single-worker runs,
 *         unbounded sources, or tight {@link MemoryTracker} budgets;</li>
 *     <li>Parallel stored mode ({@link StoredWindow}): 3-stage all-core parallel window evaluation once input size
 *         exceeds the crossover threshold with safe memory headroom.</li>
 * </ul>
 */
final class AdaptiveWindowInput implements SegmentInput {
    /**
     * Crossover threshold for heavy unpartitioned window calls (sliding ROWS/RANGE, IGNORE NULLS,
     * stats/EMA/DECIMAL): 4 * PART_ROW_COUNT (262,144 rows).
     */
    static final long PARALLEL_THRESHOLD = 4L * NativeWindow.PART_ROW_COUNT;

    private final DriverSegment segment;
    private final WindowStep step;
    private final StoredWindow stored;
    private final StreamedWindow streamed;
    private final ObjList<WindowStream> streams;
    private final SegmentRows upstreamRows;
    private final BatchOpen.Step chooseAndOpenStep = this::chooseAndOpen;
    private final BatchOpen.Step openStoredStep = this::openStored;
    private final UpstreamHost upstreamHost = new UpstreamHost();
    private @Nullable PlanAnalysis analysis;
    private int activeDrivers;
    private boolean isSegmentOpen;
    private boolean isStored;
    private boolean isUpstreamOpen;
    private int nextPart;
    private int partCount;

    AdaptiveWindowInput(
            DriverSegment segment,
            SegmentRows upstreamRows,
            WindowStep step,
            StoredWindow stored,
            StreamedWindow streamed,
            ObjList<WindowStream> streams
    ) {
        this.segment = segment;
        this.upstreamRows = upstreamRows;
        this.step = step;
        this.stored = stored;
        this.streamed = streamed;
        this.streams = streams;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        isStored = false;
        isSegmentOpen = false;
        isUpstreamOpen = true;
        activeDrivers = segment.getDriverCount();
        nextPart = 0;
        partCount = 0;
        analysis = PlanAnalysis.of(open.getExecutionContext());
        upstreamRows.beginOpen(open);
        open.then(chooseAndOpenStep);
    }

    @Override
    public long calculateSize() {
        return isStored ? segment.calculateSize() : upstreamRows.calculateSize(false);
    }

    @Override
    public boolean canOverlap() {
        return isStored || upstreamRows.getSpec().getScheduler().canOverlap();
    }

    @Override
    public void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
        upstreamRows.collectUnbuiltProducedFilters(out);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return upstreamRows.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, streams);
        failure = Misc.freeBestEffort(failure, streamed);
        failure = Misc.freeBestEffort(failure, segment);
        failure = Misc.freeBestEffort(failure, stored);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void finishRead() {
        if (isStored) {
            stored.freeRows();
        } else {
            upstreamRows.finishRead();
        }
    }

    @Override
    public int getBusyDriverCount() {
        return isStored ? segment.getBusyDriverCount() : upstreamRows.getBusyDriverCount();
    }

    @Override
    public int getPhaseCount() {
        return Math.max(1, upstreamRows.getPhaseCount());
    }

    @Override
    public boolean hasSmallSecondInputs() {
        return isStored || upstreamRows.hasSmallSecondInputs();
    }

    @Override
    public boolean isScanned() {
        return upstreamRows.getInput().isScanned();
    }

    @Override
    public boolean isSelfContained() {
        return segment.isSelfContained();
    }

    @Override
    public boolean isSolo(int phase) {
        return !isStored && phase < upstreamRows.getPhaseCount() && upstreamRows.isSolo(phase);
    }

    @Override
    public boolean needsPreparation(int phase) {
        return phase == 0 || (!isStored && phase < upstreamRows.getPhaseCount() && upstreamRows.needsPreparation(phase));
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Reader(driver);
    }

    @Override
    public int morselCount(int morselRowLimit) {
        return isStored ? SegmentInput.super.morselCount(morselRowLimit) : upstreamRows.morselCount();
    }

    @Override
    public int morselRowLimit(int phase) {
        return isStored || phase >= upstreamRows.getPhaseCount() ? Integer.MAX_VALUE : upstreamRows.morselRowLimit(phase);
    }

    @Override
    public int nextPhase(int phase) {
        if (isStored) {
            return getPhaseCount();
        }
        return phase < upstreamRows.getPhaseCount() ? upstreamRows.nextPhase(phase) : getPhaseCount();
    }

    @Override
    public long ownedRowBytes() {
        return upstreamRows.ownedRowBytes();
    }

    @Override
    public int prepare(int phase, SegmentPreparation.Host host) {
        if (isStored) {
            if (phase > 0) {
                return getPhaseCount();
            }
            final BatchView batch = segment.next();
            assert batch == null : "a window kept its rows and put some out";
            partCount = Math.toIntExact(stored.getPartCount());
            if (partCount <= 1) {
                host.useOwner();
            }
            return phase;
        }
        if (phase >= upstreamRows.getPhaseCount()) {
            return getPhaseCount();
        }
        if (!upstreamRows.needsPreparation(phase)) {
            return phase;
        }
        final int next = upstreamHost.prepare(phase, host);
        return next < upstreamRows.getPhaseCount() ? next : getPhaseCount();
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return isStored ? segment.preDynamicFilterReportedSize() : upstreamRows.preDynamicFilterReportedSize();
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        if (isStored) {
            stored.readEvidence(sink);
            // segment opened with the execution, which reads its evidence directly
        } else {
            upstreamRows.readEvidence(sink);
        }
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
        if (isSegmentOpen) {
            isSegmentOpen = false;
            isUpstreamOpen = false;
            return stored.release(segment.release(failure));
        }
        if (isUpstreamOpen) {
            isUpstreamOpen = false;
            return upstreamRows.release(upstreamRows.releasePreparations(failure));
        }
        return failure;
    }

    @Override
    public long reportedSize() {
        return isStored ? segment.reportedSize() : upstreamRows.reportedSize();
    }

    @Override
    public long rowBound() {
        return isStored ? segment.rowBound() : upstreamRows.rowBound();
    }

    @Override
    public void seedFirstObservations() {
        if (!isStored) {
            upstreamRows.seedFirstObservations();
        }
    }

    @Override
    public void setDriverCount(int driverCount) {
        activeDrivers = driverCount;
        streamed.setDriverCount(driverCount);
        if (!isStored) {
            upstreamRows.setDriverCount(driverCount);
        }
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return isStored ? NativeWindow.PART_ROW_COUNT : upstreamRows.sizeMorsels(morselRows, driverCount);
    }

    @Override
    public void stop() {
        if (isStored) {
            segment.stop();
        } else {
            upstreamRows.stop();
        }
    }

    @Override
    public boolean waitsForEarlierPhases(int phase) {
        return !isStored && phase < upstreamRows.getPhaseCount() && upstreamRows.waitsForEarlierPhases(phase);
    }

    @Override
    public long workBound() {
        return isStored ? segment.rowBound() : upstreamRows.workBound();
    }

    private void chooseAndOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext ctx = open.getExecutionContext();
        isStored = shouldUseStored(ctx);
        if (isStored) {
            isSegmentOpen = true;
            segment.beginOpenWithOpenRows(open);
            open.then(openStoredStep);
        }
    }

    private void openStored(BatchOpen opened) throws SqlException {
        stored.open(opened.getExecutionContext(), segment.rowBound());
        segment.deliverLocally(stored);
    }

    private boolean shouldUseStored(SqlExecutionContext ctx) {
        if (!segment.hasActiveWorkers(ctx)) {
            return false;
        }
        final long hookThreshold = ctx.getCairoEngine().getBatchTestHooks().getUnpartitionedWindowParallelRows();
        final long threshold = hookThreshold > 0 ? hookThreshold : PARALLEL_THRESHOLD;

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
        if (tracker != null && tracker.hasLimit()) {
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
            final long bytesPerRow = step.estimateStoredBytesPerRow(canShareNativePages);
            final long maxAllowed = Math.max(0L, tracker.getAvailableBytes()) / 4;
            if (bytesPerRow <= 0 || worstRows > maxAllowed / bytesPerRow) {
                return false;
            }
        }
        return true;
    }

    private final class UpstreamHost implements SegmentPreparation.Host {
        private @Nullable SegmentPreparation.Host delegate;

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

        int prepare(int phase, SegmentPreparation.Host host) {
            delegate = host;
            try {
                return upstreamRows.prepare(phase, this);
            } finally {
                delegate = null;
            }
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
    }

    /**
     * Per-driver source switching cleanly between {@link StoredWindow.Reader} (when {@code isStored == true})
     * and {@link DriverPipeline} + {@link WindowStream} (when {@code isStored == false}).
     */
    private final class Reader implements DriverSource {
        private final BufferPool pool = new BufferPool();
        private final BatchView output = new BatchView(step.getMetadata().getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool);
        private final WindowSymbols storedSymbols = new WindowSymbols(step);
        private final StoredWindow.Reader storedRows = stored.newReader(storedSymbols);
        private final WindowStream stream;
        private final DriverPipeline upstreamPipeline;
        private final AsyncQueryErrorState deferredError = new AsyncQueryErrorState();
        private final BatchOpen.Step openStreamStep = this::openStream;
        private long demand = Long.MAX_VALUE;
        private long enoughRows = Long.MAX_VALUE;
        private boolean hasDeferredError;
        private boolean hasStoredRows;
        private boolean isEndingMorsel;
        private boolean isMorselDone;
        private boolean isOpenedStored;
        private boolean isOpenedStreamed;
        private int part;
        private @Nullable AsyncQueryErrorState pendingError;
        private @Nullable BatchView pendingInput;

        private Reader(int driver) {
            this.upstreamPipeline = segment.getDriver(driver).getPipeline();
            this.stream = streams.getQuick(driver);
        }

        @Override
        public void addDecodeEvidence(ExchangeEvidence sink) {
            if (!isStored) {
                upstreamPipeline.getSource().addDecodeEvidence(sink);
            }
        }

        @Override
        public long aheadWindowBytes() {
            return isStored ? 0 : upstreamPipeline.getSource().aheadWindowBytes();
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            final SqlExecutionContext ctx = open.getExecutionContext();
            demand = Long.MAX_VALUE;
            enoughRows = Long.MAX_VALUE;
            hasDeferredError = false;
            deferredError.clear();
            hasStoredRows = false;
            isEndingMorsel = false;
            isMorselDone = false;
            pendingError = null;
            pendingInput = null;
            pool.open(ctx);
            output.open(ctx.getMemoryTracker());
            if (isStored) {
                isOpenedStored = true;
                isOpenedStreamed = false;
                storedSymbols.open(segment);
            } else {
                isOpenedStored = false;
                isOpenedStreamed = true;
                upstreamPipeline.serveNormalBatches();
                upstreamPipeline.beginOpen(open);
                open.then(openStreamStep);
            }
        }

        private void openStream(BatchOpen open) throws SqlException {
            stream.beginOpen(upstreamPipeline, upstreamRows.reportedSize(), open);
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            return !isStored && phase < upstreamRows.getPhaseCount() && upstreamPipeline.canClaimAtOnce(phase);
        }

        @Override
        public int claimedRows() {
            return isStored ? 0 : upstreamPipeline.claimedRows();
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            if (isStored) {
                if (phase > 0 || nextPart == partCount) {
                    return false;
                }
                part = nextPart++;
                return true;
            }
            return phase < upstreamRows.getPhaseCount() && upstreamPipeline.claim(phase, maxRows);
        }

        @Override
        public void close() {
            // `segment` owns `upstreamPipeline` and `AdaptiveWindowInput` owns `stream`.
            CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(null, output)));
        }

        @Override
        public void demand(long rows, long enoughRows) {
            this.demand = rows;
            this.enoughRows = enoughRows;
        }

        @Override
        public void finishFrame() {
            if (!isStored) {
                upstreamPipeline.getSource().finishFrame();
            }
        }

        @Override
        public void forgetPages() {
            if (!isStored) {
                upstreamPipeline.getSource().forgetPages();
            }
        }

        @Override
        public int getBatchRows() {
            return isStored ? BatchRuntime.BATCH_ROW_COUNT : upstreamPipeline.getSource().getBatchRows();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return isStored ? storedSymbols.getSymbolTable(columnIndex) : stream.getSymbolTable(columnIndex);
        }

        @Override
        public boolean isHeld() {
            return !isStored && upstreamPipeline.getSource().isHeld();
        }

        @Override
        public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
            if (isStored) {
                return failure;
            }
            pendingInput = null;
            pendingError = null;
            hasDeferredError = false;
            deferredError.clear();
            isEndingMorsel = false;
            isMorselDone = false;
            failure = stream.leaveMorsel(failure);
            return upstreamPipeline.leaveMorsel(failure);
        }

        @Override
        public void limitWindow(int rows) {
            if (!isStored) {
                upstreamPipeline.getSource().limitWindow(rows);
            }
        }

        @Override
        public boolean looksUpFrames() {
            return !isStored && upstreamPipeline.looksUpFrames();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return isStored ? storedSymbols.newSymbolTable(columnIndex) : stream.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            if (isStored) {
                if (!hasStoredRows) {
                    return null;
                }
                output.setRowCount(0);
                output.setRowError(null);
                hasStoredRows = storedRows.next(output);
                return output;
            }
            if (isMorselDone) {
                return null;
            }
            if (pendingInput == null && pendingError == null && !hasDeferredError && !isEndingMorsel) {
                BatchView in = null;
                try {
                    in = upstreamPipeline.next(demand, enoughRows);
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
            if (isStored) {
                storedRows.begin(part);
                hasStoredRows = true;
            } else {
                upstreamPipeline.openMorsel(ordinal);
                stream.openMorsel(ordinal);
                pendingInput = null;
                pendingError = null;
                hasDeferredError = false;
                deferredError.clear();
                isEndingMorsel = false;
                isMorselDone = false;
            }
        }

        @Override
        public long pendingPageBytes(int rows) {
            return isStored ? 0 : upstreamPipeline.getSource().pendingPageBytes(rows);
        }

        @Override
        public int pendingWindowRows() {
            return isStored || upstreamPipeline.isReadingLateRows() ? 0 : upstreamPipeline.getSource().pendingWindowRows();
        }

        @Override
        public void readEvidence(ExchangeEvidence sink) {
            if (!isStored) {
                upstreamPipeline.readEvidence(sink);
            }
        }

        @Override
        public long readWindowBytes(long windowBytes) {
            return isStored ? 0 : upstreamPipeline.getSource().readWindowBytes(windowBytes);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            hasStoredRows = false;
            pendingInput = null;
            pendingError = null;
            hasDeferredError = false;
            deferredError.clear();
            isEndingMorsel = false;
            isMorselDone = false;
            if (isOpenedStored) {
                isOpenedStored = false;
                storedRows.release();
                failure = storedSymbols.release(failure);
            }
            if (isOpenedStreamed) {
                isOpenedStreamed = false;
                failure = stream.release(failure);
                failure = upstreamPipeline.release(failure);
            }
            return pool.release(output.release(failure));
        }

        @Override
        public boolean hasSpareMemory() {
            return !isStored && upstreamPipeline.getSource().hasSpareMemory();
        }

        @Override
        public void releaseSpareMemory() {
            if (!isStored) {
                upstreamPipeline.getSource().releaseSpareMemory();
            }
        }

        @Override
        public void rewindFilter() {
            if (!isStored) {
                upstreamPipeline.getSource().rewindFilter();
            }
        }

        @Override
        public void setBatchByteLimit(long bytes) {
            if (!isStored) {
                upstreamPipeline.setBatchByteLimit(bytes);
            }
        }

        @Override
        public void setBatchRows(int rows) {
            if (!isStored) {
                upstreamPipeline.getSource().setBatchRows(rows);
            }
        }

        @Override
        public void setWindowByteLimit(long bytes) {
            if (!isStored) {
                upstreamPipeline.getSource().setWindowByteLimit(bytes);
            }
        }

        @Override
        public long windowByteLimit(BufferOwner owner) {
            return isStored ? 0 : upstreamPipeline.getSource().windowByteLimit(owner);
        }

        @Override
        public long windowRowBytes() {
            return isStored ? 0 : upstreamPipeline.getSource().windowRowBytes();
        }
    }
}
