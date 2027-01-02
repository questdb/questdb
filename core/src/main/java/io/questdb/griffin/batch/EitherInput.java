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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.AtomicFrameSlice;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The input of a segment that reads one of two {@link SegmentInput} branches, whichever {@link #chosen} names once an
 * execution opened: the inputs of a join step, see {@code JoinSides}, the reads that a guard chooses between, see
 * {@link GuardedInput}, or an adaptive window choosing between stored and streamed execution. Each driver holds a
 * source over both branches and forwards to the chosen one.
 */
public abstract class EitherInput implements SegmentInput {
    protected final SegmentInput first;
    protected final SegmentInput second;

    protected EitherInput(SegmentInput first, SegmentInput second) {
        this.first = first;
        this.second = second;
    }

    @Override
    public final boolean applyRuntimeFilters() {
        return chosen().applyRuntimeFilters();
    }

    @Override
    public final long calculateSize() {
        return chosen().calculateSize();
    }

    @Override
    public final boolean canOpenDriversLate() {
        return first.canOpenDriversLate() && second.canOpenDriversLate();
    }

    @Override
    public final boolean canOpenLate() {
        return isChosen() ? chosen().canOpenLate() : first.canOpenLate() && second.canOpenLate();
    }

    @Override
    public final boolean canOverlap() {
        return chosen().canOverlap();
    }

    @Override
    public final void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        chosen().collectUnbuiltProducedFilters(out);
    }

    @Override
    public void finishRead() {
        chosen().finishRead();
    }

    @Override
    public final int getBusyDriverCount() {
        return chosen().getBusyDriverCount();
    }

    @Override
    public final int getPhaseCount() {
        return Math.max(first.getPhaseCount(), second.getPhaseCount());
    }

    @Override
    public final boolean hasCostlyRows() {
        return chosen().hasCostlyRows();
    }

    @Override
    public final boolean hasRuntimeFilters() {
        return first.hasRuntimeFilters() || second.hasRuntimeFilters();
    }

    @Override
    public final boolean hasSmallSecondInputs() {
        return chosen().hasSmallSecondInputs();
    }

    @Override
    public final boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return chosen().hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public boolean isScanned() {
        return first.isScanned() && second.isScanned();
    }

    @Override
    public final boolean isSelfContained() {
        return first.isSelfContained() && second.isSelfContained();
    }

    @Override
    public final boolean isSolo(int phase) {
        return hasPhase(phase) && chosen().isSolo(phase);
    }

    @Override
    public final int morselCount(int morselRowLimit) {
        return chosen().morselCount(morselRowLimit);
    }

    @Override
    public final int morselRowLimit(int phase) {
        return hasPhase(phase) ? chosen().morselRowLimit(phase) : Integer.MAX_VALUE;
    }

    /**
     * Before an execution chose its branch, whether either needs to prepare its first phase, which {@link #prepare}
     * then does where the chosen one needs it.
     */
    @Override
    public final boolean needsPreparation(int phase) {
        if (isChosen()) {
            return hasPhase(phase) && chosen().needsPreparation(phase);
        }
        return phase == 0 ? first.needsPreparation(0) || second.needsPreparation(0) : hasPhase(phase) && chosen().needsPreparation(phase);
    }

    @Override
    public final DriverSource newDriverSource(int driver) {
        return new Reader(driver);
    }

    @Override
    public final int nextPhase(int phase) {
        return hasPhase(phase) ? chosen().nextPhase(phase) : getPhaseCount();
    }

    @Override
    public final long ownedRowBytes() {
        final long firstBytes = first.ownedRowBytes();
        final long secondBytes = second.ownedRowBytes();
        return firstBytes < 0 || secondBytes < 0 ? -1 : Math.max(firstBytes, secondBytes);
    }

    @Override
    public final long preDynamicFilterReportedSize() {
        return chosen().preDynamicFilterReportedSize();
    }

    @Override
    public final int prepare(int phase, SegmentPreparation.Host host) {
        if (!hasPhase(phase)) {
            return getPhaseCount();
        }
        final SegmentInput input = chosen();
        if (!input.needsPreparation(phase)) {
            return phase;
        }
        final int next = input.prepare(phase, host);
        return next < input.getPhaseCount() ? next : getPhaseCount();
    }

    @Override
    public final long reportedSize() {
        return chosen().reportedSize();
    }

    @Override
    public final boolean retainsNativePages() {
        return isChosen() ? chosen().retainsNativePages() : first.retainsNativePages() && second.retainsNativePages();
    }

    @Override
    public final long rowBound() {
        return chosen().rowBound();
    }

    @Override
    public final void seedFirstObservations() {
        chosen().seedFirstObservations();
    }

    @Override
    public void setDriverCount(int driverCount) {
        chosen().setDriverCount(driverCount);
    }

    @Override
    public final int sizeMorsels(int morselRows, int driverCount) {
        return chosen().sizeMorsels(morselRows, driverCount);
    }

    @Override
    public final int sizeMorsels(int morselRows, int driverCount, int workFactor) {
        return chosen().sizeMorsels(morselRows, driverCount, workFactor);
    }

    @Override
    public final void stop() {
        chosen().stop();
    }

    @Override
    public final boolean waitsForEarlierPhases(int phase) {
        return hasPhase(phase) && chosen().waitsForEarlierPhases(phase);
    }

    @Override
    public final long workBound() {
        return chosen().workBound();
    }

    /**
     * The input of the execution, one of the two, also before it chose them.
     */
    public abstract SegmentInput chosen();

    /**
     * Whether the open execution has chosen a branch.
     */
    protected abstract boolean isChosen();

    /**
     * Whether the chosen branch has {@code phase}, which only the other branch may have.
     */
    private boolean hasPhase(int phase) {
        return phase < chosen().getPhaseCount();
    }

    /**
     * {@link SegmentRows} adapted as a {@link SegmentInput} branch for {@link EitherInput}, with per-driver
     * {@link DriverPipeline}s shared across every segment that reads it.
     */
    public static class Rows implements SegmentInput {
        // by driver, once a segment took a source of the driver
        private final ObjList<DriverPipeline> pipelines = new ObjList<>();
        protected final SegmentRows rows;

        /**
         * Takes {@code rows}.
         */
        public Rows(SegmentRows rows) {
            this.rows = rows;
        }

        @Override
        public boolean applyRuntimeFilters() {
            return rows.applyRuntimeFilters();
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            rows.beginOpen(open);
        }

        @Override
        public long calculateSize() {
            return rows.calculateSize(false);
        }

        @Override
        public boolean canOpenDriversLate() {
            return rows.canOpenLate();
        }

        @Override
        public boolean canOverlap() {
            return rows.getSpec().getScheduler().canOverlap();
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeObjListBestEffort(null, pipelines), rows));
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            rows.collectUnbuiltProducedFilters(out);
        }

        @Override
        public void finishRead() {
            rows.finishRead();
        }

        public SegmentRows get() {
            return rows;
        }

        @Override
        public int getBusyDriverCount() {
            return rows.getBusyDriverCount();
        }

        @Override
        public int getPhaseCount() {
            return rows.getPhaseCount();
        }

        @Override
        public boolean hasCostlyRows() {
            return rows.hasCostlyRows();
        }

        @Override
        public boolean hasRuntimeFilters() {
            return rows.hasRuntimeFilters();
        }

        @Override
        public boolean hasSmallSecondInputs() {
            return rows.hasSmallSecondInputs();
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return rows.hasUnreadyRuntimeFilter(candidates);
        }

        @Override
        public boolean isScanned() {
            return rows.getInput().isScanned();
        }

        @Override
        public boolean isSelfContained() {
            return rows.isSelfContained();
        }

        @Override
        public boolean isSolo(int phase) {
            return rows.isSolo(phase);
        }

        @Override
        public int morselCount(int morselRowLimit) {
            return rows.morselCount();
        }

        @Override
        public int morselRowLimit(int phase) {
            return rows.morselRowLimit(phase);
        }

        @Override
        public boolean needsPreparation(int phase) {
            return rows.needsPreparation(phase);
        }

        @Override
        public DriverSource newDriverSource(int driver) {
            return new RowsSource(pipeline(driver));
        }

        @Override
        public int nextPhase(int phase) {
            return rows.nextPhase(phase);
        }

        @Override
        public long ownedRowBytes() {
            return rows.ownedRowBytes();
        }

        @Override
        public long preDynamicFilterReportedSize() {
            return rows.preDynamicFilterReportedSize();
        }

        @Override
        public int prepare(int phase, SegmentPreparation.Host host) {
            return rows.prepare(phase, host);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return rows.release(rows.releasePreparations(failure));
        }

        @Override
        public @Nullable Throwable releasePreparations(@Nullable Throwable failure) {
            return rows.releasePreparations(failure);
        }

        @Override
        public long reportedSize() {
            return rows.reportedSize();
        }

        @Override
        public boolean retainsNativePages() {
            return rows.retainsNativePages();
        }

        @Override
        public long rowBound() {
            return rows.rowBound();
        }

        @Override
        public void seedFirstObservations() {
            rows.seedFirstObservations();
        }

        @Override
        public void setDriverCount(int driverCount) {
            rows.setDriverCount(driverCount);
        }

        @Override
        public int sizeMorsels(int morselRows, int driverCount) {
            return rows.sizeMorsels(morselRows, driverCount);
        }

        @Override
        public int sizeMorsels(int morselRows, int driverCount, int workFactor) {
            return rows.sizeMorsels(morselRows, driverCount, workFactor);
        }

        @Override
        public void stop() {
            rows.stop();
        }

        @Override
        public boolean waitsForEarlierPhases(int phase) {
            return rows.waitsForEarlierPhases(phase);
        }

        @Override
        public long workBound() {
            return rows.workBound();
        }

        private DriverPipeline pipeline(int driver) {
            DriverPipeline pipeline = pipelines.getQuiet(driver);
            if (pipeline == null) {
                pipeline = rows.newInputPipeline(driver);
                pipelines.extendAndSet(driver, pipeline);
            }
            return pipeline;
        }
    }

    private static final class RowsSource extends PipelineSource {
        private RowsSource(DriverPipeline pipeline) {
            this.pipeline = pipeline;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            super.beginOpen(open);
            pipeline.beginOpen(open);
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            return pipeline.canClaimAtOnce(phase);
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            return pipeline.claim(phase, maxRows);
        }

        /**
         * {@link Rows} owns the shared pipelines across every segment that reads them.
         */
        @Override
        public void close() {
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return pipeline.release(failure);
        }
    }

    /**
     * The source of one driver, forwarding to the chosen branch's {@link DriverSource}.
     */
    private final class Reader implements DriverSource {
        private final DriverSource firstSource;
        private final DriverSource secondSource;
        private boolean isOpen;
        private DriverSource source;

        private Reader(int driver) {
            firstSource = first.newDriverSource(driver);
            secondSource = second.newDriverSource(driver);
            source = secondSource;
        }

        @Override
        public long aheadWindowBytes() {
            return source.aheadWindowBytes();
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            source = chosen() == first ? firstSource : secondSource;
            isOpen = true;
            source.beginOpen(open);
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            return hasPhase(phase) && source.canClaimAtOnce(phase);
        }

        @Override
        public void claimAtomicSlice(AtomicFrameSlice atomic, int slice) {
            source.claimAtomicSlice(atomic, slice);
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            return hasPhase(phase) && source.claimNext(phase, maxRows);
        }

        @Override
        public int claimedRows() {
            return source.claimedRows();
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, firstSource), secondSource));
        }

        @Override
        public void demand(long rows, long enoughRows) {
            source.demand(rows, enoughRows);
        }

        @Override
        public void finishFrame() {
            source.finishFrame();
        }

        @Override
        public void forgetMorselPages() {
            source.forgetMorselPages();
        }

        @Override
        public void forgetPages() {
            source.forgetPages();
        }

        @Override
        public void freeWarmStorages() {
            source.freeWarmStorages();
        }

        @Override
        public int getBatchRows() {
            return source.getBatchRows();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return source.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasSpareMemory() {
            return source.hasSpareMemory();
        }

        @Override
        public boolean isDirectMorselSource() {
            return source.isDirectMorselSource();
        }

        @Override
        public boolean isHeld() {
            return source.isHeld();
        }

        @Override
        public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
            return isOpen ? source.leaveMorsel(failure) : failure;
        }

        @Override
        public void limitWindow(int rows) {
            source.limitWindow(rows);
        }

        @Override
        public void limitWindowBytes(long bytes) {
            source.limitWindowBytes(bytes);
        }

        @Override
        public boolean looksUpFrames() {
            return firstSource.looksUpFrames() || secondSource.looksUpFrames();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return source.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            return source.next();
        }

        @Override
        public void openMorsel(int ordinal) {
            source.openMorsel(ordinal);
        }

        @Override
        public long pendingDictionaryPageBytes() {
            return source.pendingDictionaryPageBytes();
        }

        @Override
        public long pendingPageBytes(int rows) {
            return source.pendingPageBytes(rows);
        }

        @Override
        public int pendingWindowRows() {
            return source.pendingWindowRows();
        }

        @Override
        public long readWindowBytes(long windowBytes) {
            return source.readWindowBytes(windowBytes);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (!isOpen) {
                return failure;
            }
            isOpen = false;
            return source.release(failure);
        }

        @Override
        public void releaseSpareMemory() {
            source.releaseSpareMemory();
        }

        @Override
        public void rewindFilter() {
            source.rewindFilter();
        }

        @Override
        public void serveLongBatches() {
            firstSource.serveLongBatches();
            secondSource.serveLongBatches();
        }

        @Override
        public void serveNormalBatches() {
            firstSource.serveNormalBatches();
            secondSource.serveNormalBatches();
        }

        @Override
        public void setBatchByteLimit(long bytes) {
            source.setBatchByteLimit(bytes);
        }

        @Override
        public void setBatchRows(int rows) {
            source.setBatchRows(rows);
        }

        @Override
        public void setDirectLocal() {
            firstSource.setDirectLocal();
            secondSource.setDirectLocal();
        }

        @Override
        public void setWindowByteLimit(long bytes) {
            source.setWindowByteLimit(bytes);
        }

        @Override
        public @Nullable AtomicFrameSlice tryPublishAtomicFrame(int phase, int maxRows, int baseOrdinal) {
            return hasPhase(phase) ? source.tryPublishAtomicFrame(phase, maxRows, baseOrdinal) : null;
        }

        @Override
        public long windowByteLimit(BufferOwner owner) {
            return source.windowByteLimit(owner);
        }

        @Override
        public long windowRowBytes() {
            return source.windowRowBytes();
        }
    }
}
