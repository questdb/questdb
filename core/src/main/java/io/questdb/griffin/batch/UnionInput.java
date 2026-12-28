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
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the branches of a UNION ALL as one input: the drivers read the branches one after another, see
 * {@link SegmentRows}, and hand the rows of each to the stages above the UNION, which so run once per driver whatever the
 * number of branches. A driver that finds no morsel left in a branch goes on with the next one while other drivers
 * complete theirs. The input owns the branches.
 * <p>
 * The consumer prepares a branch that needs it once the drivers reach it. As long as the drivers that work for this
 * preparation leave others idle, it begins to prepare the branches after it as well, see {@link #prepareBranch}, unless
 * the execution may end before it reads them, so none prepares a branch behind the last row its consumer reads.
 */
final class UnionInput implements SegmentInput {
    private final ObjList<Branch> branches;
    // the first phase of each branch, then the number of phases
    private final IntList firstPhases;
    // the consumer may do other work while it prepares any branch from here on
    private final int independentStart;
    private final boolean isScanned;
    private final long ownedRowBytes;
    private final ProgressWait wait = new ProgressWait();
    // the branch the last claim read, and the morsels of it that the drivers claimed, one driver at a time
    private int claimedBranch;
    private int claimedMorsels;
    // the consumer has begun to prepare the branches before it
    private int begunCount;
    private SqlExecutionContext context;
    private int driverLimit;
    // the branches whose preparation began beside that of another one or beside its readers
    private int overlappedCount;

    /**
     * Takes {@code branches}.
     */
    UnionInput(ObjList<SegmentRows> branches) {
        final int n = branches.size();
        this.branches = new ObjList<>(n);
        this.firstPhases = new IntList(n + 1);
        int phases = 0;
        int independentStart = 0;
        boolean isScanned = false;
        long ownedRowBytes = 0;
        for (int i = 0; i < n; i++) {
            final SegmentRows branch = branches.getQuick(i);
            this.branches.add(new Branch(branch));
            if (!this.branches.getQuick(i).isIndependent) {
                independentStart = i + 1;
            }
            firstPhases.add(phases);
            phases += branch.getPhaseCount();
            isScanned |= branch.getInput().isScanned();
            ownedRowBytes = ownedRowBytes < 0 || branch.ownedRowBytes() < 0 ? -1 : Math.max(ownedRowBytes, branch.ownedRowBytes());
        }
        firstPhases.add(phases);
        this.independentStart = independentStart;
        this.isScanned = isScanned;
        this.ownedRowBytes = ownedRowBytes;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final int n = branches.size();
        claimedBranch = claimedMorsels = begunCount = overlappedCount = 0;
        context = open.getExecutionContext();
        driverLimit = Math.min(branches.getQuick(0).rows.getDriverCount(), BatchRuntime.executionDriverCount(context));
        wait.of(context);
        for (int i = 0; i < n; i++) {
            final Branch branch = branches.getQuick(i);
            if (open.isPending()) {
                open.then(branch::beginOpen);
            } else {
                branch.beginOpen(open);
            }
        }
    }

    @Override
    public boolean canOpenDriversLate() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (!branches.getQuick(i).rows.canOpenLate()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean canOverlap() {
        return branches.getQuick(0).rows.getSpec().getScheduler().canOverlap();
    }

    @Override
    public boolean canPrepareAhead(int phase) {
        final int branch = branchOf(phase);
        return branch >= independentStart && phase == firstPhases.getQuick(branch);
    }

    @Override
    public long calculateSize() {
        long size = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            size = BatchSource.unionSize(size, branches.getQuick(i).rows.calculateSize(false));
        }
        return size;
    }

    @Override
    public void close() {
        Throwable failure = null;
        for (int i = 0, n = branches.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, branches.getQuick(i).rows);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void finishRead() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).rows.finishRead();
        }
    }

    @Override
    public int getBusyDriverCount() {
        return busyDriverCount(0);
    }

    @Override
    public long getMaxTimestamp() {
        long max = Long.MIN_VALUE;
        for (int i = 0, n = branches.size(); i < n; i++) {
            final long branchMax = branches.getQuick(i).rows.getInput().getMaxTimestamp();
            if (branchMax == Long.MAX_VALUE) {
                return Long.MAX_VALUE;
            }
            if (branchMax > max) {
                max = branchMax;
            }
        }
        return max;
    }

    @Override
    public int getPhaseCount() {
        return firstPhases.getLast();
    }

    @Override
    public boolean hasCostlyRows() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (branches.getQuick(i).rows.hasCostlyRows()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean hasRuntimeFilters() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (branches.getQuick(i).rows.hasRuntimeFilters()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).rows.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (branches.getQuick(i).rows.hasUnreadyRuntimeFilter(candidates)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public long preDynamicFilterReportedSize() {
        long size = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            size = BatchSource.unionSize(size, branches.getQuick(i).rows.preDynamicFilterReportedSize());
        }
        return size;
    }

    @Override
    public boolean hasSmallSecondInputs() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (!branches.getQuick(i).rows.hasSmallSecondInputs()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean isScanned() {
        return isScanned;
    }

    @Override
    public boolean isSelfContained() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (!branches.getQuick(i).rows.isSelfContained()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean isSolo(int phase) {
        final int index = branchOf(phase);
        final Branch branch = branches.getQuick(index);
        return branch.isSolo || branch.rows.isSolo(phase - firstPhases.getQuick(index));
    }

    @Override
    public int morselCount(int morselRowLimit) {
        long count = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            final int branch = branches.getQuick(i).rows.morselCount();
            if (branch == Integer.MAX_VALUE) {
                return Integer.MAX_VALUE;
            }
            count += branch;
            if (count >= Integer.MAX_VALUE) {
                return Integer.MAX_VALUE;
            }
        }
        return (int) count;
    }

    @Override
    public int morselRowLimit(int phase) {
        final int branch = branchOf(phase);
        return branches.getQuick(branch).rows.morselRowLimit(phase - firstPhases.getQuick(branch));
    }

    @Override
    public boolean needsPreparation(int phase) {
        final int branch = branchOf(phase);
        return branches.getQuick(branch).rows.needsPreparation(phase - firstPhases.getQuick(branch));
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        final int n = branches.size();
        final ObjList<DriverPipeline> pipelines = new ObjList<>(n);
        for (int i = 0; i < n; i++) {
            pipelines.add(branches.getQuick(i).rows.newInputPipeline(driver));
        }
        return new Reader(pipelines);
    }

    @Override
    public int nextPhase(int phase) {
        final int branch = branchOf(phase);
        final int firstPhase = firstPhases.getQuick(branch);
        return firstPhase + branches.getQuick(branch).rows.nextPhase(phase - firstPhase);
    }

    @Override
    public long ownedRowBytes() {
        return ownedRowBytes;
    }

    @Override
    public int prepare(int phase, SegmentPreparation.Host host) {
        final int index = branchOf(phase);
        final int firstPhase = firstPhases.getQuick(index);
        final Branch branch = branches.getQuick(index);
        if (phase > firstPhase) {
            branch.host = host;
            return firstPhase + branch.rows.prepare(phase - firstPhase, branch);
        }
        if (branch.rows.needsPreparation(0)) {
            prepareBranch(index, host);
        }
        return firstPhase + branch.firstPhase;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        sink.addOverlappedPreparations(overlappedCount);
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).rows.readEvidence(sink);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            final Branch branch = branches.getQuick(i);
            failure = branch.closeWait(failure);
            final SegmentRows rows = branch.rows;
            failure = rows.release(rows.releasePreparations(failure));
        }
        try {
            wait.close();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    @Override
    public @Nullable Throwable releasePreparations(@Nullable Throwable failure) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            failure = branches.getQuick(i).rows.releasePreparations(failure);
        }
        return failure;
    }

    @Override
    public long reportedSize() {
        long size = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            size = BatchSource.unionSize(size, branches.getQuick(i).rows.reportedSize());
        }
        return size;
    }

    @Override
    public long rowBound() {
        long bound = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            bound = BatchSource.unionSize(bound, branches.getQuick(i).rows.rowBound());
        }
        return bound;
    }

    @Override
    public void seedFirstObservations() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).rows.seedFirstObservations();
        }
    }

    @Override
    public void setDriverCount(int driverCount) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).rows.setDriverCount(driverCount);
        }
    }

    @Override
    public void stop() {
        Throwable failure = null;
        for (int i = 0, n = branches.size(); i < n; i++) {
            final Branch branch = branches.getQuick(i);
            failure = branch.closeWait(failure);
            try {
                branch.rows.stop();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public boolean waitsForEarlierPhases(int phase) {
        final int branch = branchOf(phase);
        return branches.getQuick(branch).rows.waitsForEarlierPhases(phase - firstPhases.getQuick(branch));
    }

    /**
     * Each branch cuts its rows on its own.
     */
    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        int limit = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            limit = Math.max(limit, branches.getQuick(i).rows.sizeMorsels(morselRows, driverCount));
        }
        return limit;
    }

    @Override
    public long workBound() {
        long bound = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            bound = BatchSource.unionSize(bound, branches.getQuick(i).rows.workBound());
        }
        return bound;
    }

    /**
     * The end of the branches that the consumer may begin to prepare with branch {@code index}: as many as drivers, so few
     * results wait for their readers.
     */
    private int aheadEnd(int index, SegmentPreparation.Host host) {
        int end = index + 1;
        if (host.canPrepareAhead()) {
            final int limit = Math.min(branches.size(), index + driverLimit);
            while (end < limit && branches.getQuick(end).isIndependent) {
                end++;
            }
        }
        return end;
    }

    private int branchOf(int phase) {
        final int index = firstPhases.binarySearchUniqueList(phase);
        // the branch with the last phase before it
        return index < 0 ? -index - 2 : index;
    }

    /**
     * The drivers that prepare the branches from {@code first} on now, at least one for each that is not complete.
     */
    private int busyDriverCount(int first) {
        int count = 0;
        for (int i = first; i < begunCount; i++) {
            final Branch branch = branches.getQuick(i);
            if (!branch.isPrepared) {
                count += Math.max(1, branch.rows.getBusyDriverCount());
            }
        }
        return count;
    }

    /**
     * Whether a branch from {@code first} on, other than {@code index}, has a preparation that is not complete.
     */
    private boolean hasBegunOther(int first, int index) {
        for (int i = first; i < begunCount; i++) {
            if (i != index && !branches.getQuick(i).isPrepared) {
                return true;
            }
        }
        return false;
    }

    /**
     * Completes the preparation of branch {@code index}, and begins or goes on with those after it while the drivers of the
     * ones begun leave another idle. These wait where they are once the branch is complete, and go on with the next call.
     * It may return with saved state after registering a task wait, and the next call goes on.
     */
    private void prepareBranch(int index, SegmentPreparation.Host host) {
        final Branch target = branches.getQuick(index);
        final boolean hasOuterWork = SideWork.isBesideOther();
        begunCount = Math.max(begunCount, index);
        wait.resume();
        // an earlier call may have prepared it ahead
        while (!target.isPrepared) {
            wait.observe();
            context.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottled();
            final int end = Math.max(begunCount, aheadEnd(index, host));
            boolean hasRun = false;
            for (int i = index; i < end; i++) {
                final Branch branch = branches.getQuick(i);
                if (i == begunCount) {
                    if (i > index && busyDriverCount(index) >= driverLimit) {
                        break;
                    }
                    if (i > index || index > 0 && hasOuterWork) {
                        overlappedCount++;
                    }
                    begunCount++;
                } else if (branch.isPrepared || branch.isWaiting()) {
                    continue;
                }
                try {
                    branch.prepare(host, hasOuterWork || begunCount < end || hasBegunOther(index, i));
                } catch (QueryPendingException e) {
                    throw e;
                } catch (Throwable th) {
                    for (int j = index; j < begunCount; j++) {
                        final Branch begun = branches.getQuick(j);
                        begun.closeWait(th);
                        try {
                            begun.rows.stop();
                        } catch (Throwable stopTh) {
                            Misc.foldCleanupFailure(th, stopTh);
                        }
                    }
                    throw th;
                }
                if (target.isPrepared) {
                    return;
                }
                hasRun = true;
            }
            // each branch begun waits on a wait it armed, whose wake signals the progress
            if (!hasRun) {
                wait.await();
            } else if (hasOuterWork || QueryTaskGroup.isHandOverDue(context)) {
                wait.yieldToSink();
            }
        }
    }

    /**
     * The rows of one branch and their preparation, for which it stands in for the segment that reads the UNION.
     */
    private final class Branch extends SideWork implements SegmentPreparation.Host {
        // whether drivers do the work of the preparation, and nothing waits for it while it waits
        private final boolean isIndependent;
        private final SegmentRows rows;
        // the first phase that holds a row, once prepared, or the number of phases
        private int firstPhase;
        private SegmentPreparation.Host host;
        private boolean isPrepared;
        private boolean isSolo;

        private Branch(SegmentRows rows) {
            this.rows = rows;
            this.isIndependent = rows.isSelfContained() && rows.getSpec().getScheduler().canOverlap();
        }

        @Override
        public boolean canPrepareAhead() {
            return host.canPrepareAhead();
        }

        @Override
        public int getActiveDriverCount() {
            return host.getActiveDriverCount();
        }

        @Override
        public long getDriverMaxTimestamp() {
            return rows.getInput().getMaxTimestamp();
        }

        @Override
        public @Nullable MorselScan getDriverScan() {
            return rows.getInput().getScan();
        }

        @Override
        public void useOneDriver() {
            isSolo = true;
        }

        /**
         * None: the drivers read the other branches too.
         */
        @Override
        public void useOwner() {
        }

        private void beginOpen(BatchOpen open) throws SqlException {
            firstPhase = 0;
            isPrepared = isSolo = false;
            reset();
            rows.beginOpen(open);
        }

        /**
         * Begins the preparation before the first phase, or goes on with it.
         */
        private void prepare(SegmentPreparation.Host host, boolean hasOtherWork) {
            this.host = host;
            isPrepared = proceed(hasOtherWork);
        }

        @Override
        void run() {
            firstPhase = rows.prepare(0, this);
        }

        @Override
        void signal() {
            wait.signal();
        }
    }

    /**
     * The source of one driver, which runs the pipeline of the branch that holds its morsel.
     */
    private final class Reader extends PipelineSource {
        private final ObjList<DriverPipeline> pipelines;
        private int branch;
        // the place of the claimed morsel among those of its branch
        private int ordinal;

        private Reader(ObjList<DriverPipeline> pipelines) {
            this.pipelines = pipelines;
            pipeline = pipelines.getQuick(0);
        }

        @Override
        public boolean looksUpFrames() {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                if (pipelines.getQuick(i).looksUpFrames()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void addDecodeEvidence(ExchangeEvidence sink) {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).getSource().addDecodeEvidence(sink);
            }
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            super.beginOpen(open);
            branch = 0;
            pipeline = pipelines.getQuick(0);
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                final DriverPipeline next = pipelines.getQuick(i);
                if (open.isPending()) {
                    open.then(next::beginOpen);
                } else {
                    next.beginOpen(open);
                }
            }
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            if (phase < firstPhases.getQuick(branch + 1)) {
                return pipeline.canClaimAtOnce(phase - firstPhases.getQuick(branch));
            }
            if (pipeline.getSource().hasSpareMemory()) {
                return false;
            }
            final int nextBranch = branchOf(phase);
            return pipelines.getQuick(nextBranch).canClaimAtOnce(phase - firstPhases.getQuick(nextBranch));
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            if (phase >= firstPhases.getQuick(branch + 1)) {
                pipeline.getSource().releaseSpareMemory();
                branch = branchOf(phase);
                pipeline = pipelines.getQuick(branch);
            }
            if (!pipeline.claim(phase - firstPhases.getQuick(branch), maxRows)) {
                return false;
            }
            if (claimedBranch != branch) {
                claimedBranch = branch;
                claimedMorsels = 0;
            }
            ordinal = claimedMorsels++;
            return true;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, pipelines));
        }

        /**
         * A stage of a branch takes the morsels of the branch by their order from 0 on.
         */
        @Override
        public void openMorsel(int ordinal) {
            pipeline.openMorsel(this.ordinal);
        }

        @Override
        public void readEvidence(ExchangeEvidence sink) {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).readEvidence(sink);
            }
        }

        @Override
        public long readWindowBytes(long windowBytes) {
            long bytes = 0;
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                final long branchBytes = pipelines.getQuick(i).getSource().readWindowBytes(windowBytes);
                if (branchBytes < 0) {
                    return -1;
                }
                bytes = Math.max(bytes, branchBytes);
            }
            return bytes;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                failure = pipelines.getQuick(i).release(failure);
            }
            return failure;
        }

        @Override
        public void serveLongBatches() {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).serveLongBatches();
            }
        }

        @Override
        public void serveNormalBatches() {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).serveNormalBatches();
            }
        }

        @Override
        public void setBatchByteLimit(long bytes) {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).setBatchByteLimit(bytes);
            }
        }

        @Override
        public void freeWarmStorages() {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).getSource().freeWarmStorages();
            }
        }

        @Override
        public void limitWindowBytes(long bytes) {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).getSource().limitWindowBytes(bytes);
            }
        }

        @Override
        public void setWindowByteLimit(long bytes) {
            for (int i = 0, n = pipelines.size(); i < n; i++) {
                pipelines.getQuick(i).getSource().setWindowByteLimit(bytes);
            }
        }
    }
}
