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
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The input of a segment that reads one of two rows, whichever {@link #chosen} names once an execution opened: the
 * inputs of a join step, see {@code JoinSides}, or the reads that a guard chooses between, see {@link GuardedInput}. Each
 * driver has a pipeline over either and runs that over the chosen one.
 */
public abstract class EitherInput implements SegmentInput {
    final Rows first;
    final Rows second;

    /**
     * An input of {@code first} or {@code second}, which as many drivers put out and which the subclass owns.
     */
    public EitherInput(Rows first, Rows second) {
        assert first.rows.getDriverCount() == second.rows.getDriverCount();
        this.first = first;
        this.second = second;
    }

    @Override
    public final boolean applyRuntimeFilters() {
        return rows().applyRuntimeFilters();
    }

    @Override
    public final long calculateSize() {
        return rows().calculateSize(false);
    }

    @Override
    public final boolean hasRuntimeFilters() {
        return first.rows.hasRuntimeFilters() || second.rows.hasRuntimeFilters();
    }

    @Override
    public final void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
        rows().collectUnbuiltProducedFilters(out);
    }

    @Override
    public final boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return rows().hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public final long preDynamicFilterReportedSize() {
        return rows().preDynamicFilterReportedSize();
    }

    @Override
    public final boolean canOpenDriversLate() {
        return first.rows.canOpenLate() && second.rows.canOpenLate();
    }

    @Override
    public final boolean canOverlap() {
        return rows().getSpec().getScheduler().canOverlap();
    }

    @Override
    public final int getBusyDriverCount() {
        return rows().getBusyDriverCount();
    }

    @Override
    public final int getPhaseCount() {
        return Math.max(first.rows.getPhaseCount(), second.rows.getPhaseCount());
    }

    @Override
    public final boolean hasCostlyRows() {
        return rows().hasCostlyRows();
    }

    @Override
    public final boolean hasSmallSecondInputs() {
        return rows().hasSmallSecondInputs();
    }

    @Override
    public final boolean isScanned() {
        return first.rows.getInput().isScanned() && second.rows.getInput().isScanned();
    }

    @Override
    public final boolean isSelfContained() {
        return first.rows.isSelfContained() && second.rows.isSelfContained();
    }

    @Override
    public final boolean isSolo(int phase) {
        return hasPhase(phase) && rows().isSolo(phase);
    }

    @Override
    public final int morselCount(int morselRowLimit) {
        return rows().morselCount();
    }

    @Override
    public final int morselRowLimit(int phase) {
        return rows().morselRowLimit(phase);
    }

    /**
     * Before an execution chose its rows, whether either needs to prepare its first phase, which {@link #prepare} then
     * does where the chosen one needs it.
     */
    @Override
    public final boolean needsPreparation(int phase) {
        return phase == 0 ? first.rows.needsPreparation(0) || second.rows.needsPreparation(0) : hasPhase(phase) && rows().needsPreparation(phase);
    }

    @Override
    public final DriverSource newDriverSource(int driver) {
        return new Reader(driver);
    }

    @Override
    public final int nextPhase(int phase) {
        return hasPhase(phase) ? rows().nextPhase(phase) : phase + 1;
    }

    @Override
    public final long ownedRowBytes() {
        final long firstBytes = first.rows.ownedRowBytes();
        final long secondBytes = second.rows.ownedRowBytes();
        return firstBytes < 0 || secondBytes < 0 ? -1 : Math.max(firstBytes, secondBytes);
    }

    @Override
    public final int prepare(int phase, SegmentPreparation.Host host) {
        if (!hasPhase(phase)) {
            return phase;
        }
        final int next = rows().prepare(phase, host);
        return next < rows().getPhaseCount() ? next : getPhaseCount();
    }

    @Override
    public final void readEvidence(ExchangeEvidence sink) {
        rows().readEvidence(sink);
    }

    @Override
    public final int sizeMorsels(int morselRows, int driverCount) {
        return rows().sizeMorsels(morselRows, driverCount);
    }

    @Override
    public final long reportedSize() {
        return rows().reportedSize();
    }

    @Override
    public final long rowBound() {
        return rows().rowBound();
    }

    @Override
    public final void seedFirstObservations() {
        rows().seedFirstObservations();
    }

    @Override
    public final void setDriverCount(int driverCount) {
        rows().setDriverCount(driverCount);
    }

    @Override
    public final void stop() {
        rows().stop();
    }

    @Override
    public final boolean waitsForEarlierPhases(int phase) {
        return hasPhase(phase) && rows().waitsForEarlierPhases(phase);
    }

    @Override
    public final long workBound() {
        return rows().workBound();
    }

    /**
     * The rows of the execution, one of the two, also before it chose them.
     */
    public abstract Rows chosen();

    /**
     * Whether the rows of the execution have {@code phase}, which only the others may have.
     */
    private boolean hasPhase(int phase) {
        return phase < rows().getPhaseCount();
    }

    private SegmentRows rows() {
        return chosen().rows;
    }

    /**
     * Rows that an execution may choose, with the pipeline of each driver over them, which the drivers of every segment
     * that reads them share.
     */
    public static final class Rows implements QuietCloseable {
        // by driver, once a segment took a source of the driver
        private final ObjList<DriverPipeline> pipelines = new ObjList<>();
        private final SegmentRows rows;

        /**
         * Takes {@code rows}.
         */
        public Rows(SegmentRows rows) {
            this.rows = rows;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeObjListBestEffort(null, pipelines), rows));
        }

        public SegmentRows get() {
            return rows;
        }

        public @Nullable Throwable release(@Nullable Throwable failure) {
            return rows.release(rows.releasePreparations(failure));
        }

        public @Nullable Throwable releasePreparations(@Nullable Throwable failure) {
            return rows.releasePreparations(failure);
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

    /**
     * The source of one driver, over its pipeline of the rows that the execution chose.
     */
    private final class Reader extends PipelineSource {
        private final DriverPipeline firstPipeline;
        private final DriverPipeline secondPipeline;
        private boolean isOpen;

        private Reader(int driver) {
            firstPipeline = first.pipeline(driver);
            secondPipeline = second.pipeline(driver);
            pipeline = secondPipeline;
        }

        @Override
        public void addDecodeEvidence(ExchangeEvidence sink) {
            pipeline.getSource().addDecodeEvidence(sink);
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            super.beginOpen(open);
            pipeline = chosen() == first ? firstPipeline : secondPipeline;
            isOpen = true;
            pipeline.beginOpen(open);
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            return hasPhase(phase) && pipeline.claim(phase, maxRows);
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            return hasPhase(phase) && pipeline.canClaimAtOnce(phase);
        }

        /**
         * The rows own the pipelines, which the drivers of several segments may read.
         */
        @Override
        public void close() {
        }

        @Override
        public boolean looksUpFrames() {
            return firstPipeline.looksUpFrames() || secondPipeline.looksUpFrames();
        }

        @Override
        public void readEvidence(ExchangeEvidence sink) {
            pipeline.readEvidence(sink);
        }

        @Override
        public long readWindowBytes(long windowBytes) {
            return pipeline.getSource().readWindowBytes(windowBytes);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (!isOpen) {
                return failure;
            }
            isOpen = false;
            return pipeline.release(failure);
        }

        @Override
        public void serveLongBatches() {
            firstPipeline.serveLongBatches();
            secondPipeline.serveLongBatches();
        }

        @Override
        public void serveNormalBatches() {
            firstPipeline.serveNormalBatches();
            secondPipeline.serveNormalBatches();
        }

        @Override
        public void setBatchByteLimit(long bytes) {
            pipeline.setBatchByteLimit(bytes);
        }

        @Override
        public void setWindowByteLimit(long bytes) {
            pipeline.getSource().setWindowByteLimit(bytes);
        }
    }
}
