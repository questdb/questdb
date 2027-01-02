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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.EitherInput;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The inputs of a join step that builds the one that reports fewer rows once both opened, see {@link BuildSide#SMALLER}:
 * the master when it has fewer rows than the slave whatever a filter leaves of it, or few of them where the slave cannot
 * tell its own, and else the slave. The segment that builds and the segment that probes read them through a {@link SegmentInput}
 * each, {@link #built()} and {@link #probed()}, over one pipeline per driver and input, so the drivers of either segment
 * read whichever input the execution gives it. The probing segment opens both inputs, before its preparations open the
 * segment that builds, which finds its input open, and releases both after it released that segment. The input of the
 * probing segment owns them.
 */
public final class JoinSides implements PhysicalJoinBuild.SideChoice, QuietCloseable {
    // Small exact/bounded input threshold where building is cheap even against a filtered peer.
    static final int SMALL_BUILD_ROWS = 65_536;
    // Tiny exact input threshold below which sampling the filtered peer is unnecessary.
    static final int TINY_EXACT_BUILD_ROWS = 4_096;
    // Minimum raw row bound on a filtered input before open-time filter sampling is worthwhile.
    static final int SMALL_SAMPLE_MIN_ROWS = 4_096;
    // Minimum peer upper bound paired with SMALL_BUILD_ROWS when both inputs are filtered.
    static final int LARGE_BOUND_ROWS = 256_000;
    // Minimum ratio between bounds/sizes to override planner order when at least one side is filtered.
    static final int DECISIVE_RATIO = 4;
    private final SegmentInput built;
    private final boolean isPlannedMasterBuilt;
    private final EitherInput.Rows master;
    private final SegmentInput probed;
    private final EitherInput.Rows slave;
    private boolean isChosen;
    private boolean isMasterBuilt;

    /**
     * Takes {@code master} and {@code slave}, which as many drivers put out.
     */
    JoinSides(SegmentRows master, SegmentRows slave, boolean isPlannedMasterBuilt) {
        this.master = new EitherInput.Rows(master);
        this.slave = new EitherInput.Rows(slave);
        this.isPlannedMasterBuilt = isPlannedMasterBuilt;
        this.built = new Side(true);
        this.probed = new Side(false);
    }

    /**
     * Anti-seesaw 3-tier open-time build-side selection:
     * <ul>
     *   <li>Tier 1 (both exact {@code preDynamicFilterReportedSize}): build strictly smaller side.</li>
     *   <li>Tier 2 (one filtered, one exact): if {@code rowBound(filtered) <= reportedSize(exact)},
     *       build filtered; else if {@code reportedSize(exact) <= 65_536} or
     *       {@code reportedSize(exact) * 4 <= rowBound(filtered)}, build exact; else keep planner order.</li>
     *   <li>Tier 3 (both filtered): build smaller {@code rowBound} only when decisively smaller
     *       ({@code smallBound * 4 <= largeBound || (smallBound <= 65_536 && largeBound > 256_000)});
     *       else keep planner order.</li>
     * </ul>
     */
    public static boolean chooseMasterBuilt(
            long masterBound,
            long masterReported,
            long slaveReported,
            long slaveBound,
            boolean isPlannedMasterBuilt
    ) {
        return chooseMasterBuilt(masterBound, masterReported, -1, slaveReported, slaveBound, -1, isPlannedMasterBuilt);
    }

    /**
     * Open-time build-side selection incorporating optional post-filter row estimates for filtered inputs.
     * When effective post-filter sizes are known for both sides (exact or sampled), builds the smaller side;
     * otherwise falls back to the 3-tier anti-seesaw bound comparison.
     */
    public static boolean chooseMasterBuilt(
            long masterBound,
            long masterReported,
            long masterEstimated,
            long slaveReported,
            long slaveBound,
            long slaveEstimated,
            boolean isPlannedMasterBuilt
    ) {
        // Tier 1: both inputs report exact pre-dynamic-filter sizes.
        if (masterReported >= 0 && slaveReported >= 0) {
            return isPlannedMasterBuilt ? masterReported <= slaveReported : masterReported < slaveReported;
        }
        // When post-filter estimates are available for the filtered side(s), compare effective sizes directly.
        final long effectiveMaster = masterReported >= 0
                ? masterReported
                : (masterEstimated >= 0 ? clampToBound(masterEstimated, masterBound) : -1);
        final long effectiveSlave = slaveReported >= 0
                ? slaveReported
                : (slaveEstimated >= 0 ? clampToBound(slaveEstimated, slaveBound) : -1);
        if (effectiveMaster >= 0 && effectiveSlave >= 0) {
            return isPlannedMasterBuilt ? effectiveMaster <= effectiveSlave : effectiveMaster < effectiveSlave;
        }
        // Tier 2: exact master vs filtered/unknown slave (no selectivity estimate available).
        if (masterReported >= 0) {
            if (slaveBound >= 0 && slaveBound <= masterReported) {
                return false;
            }
            if (masterReported <= SMALL_BUILD_ROWS || (slaveBound >= 0 && masterReported <= slaveBound / DECISIVE_RATIO)) {
                return true;
            }
            return isPlannedMasterBuilt;
        }
        // Tier 2: exact slave vs filtered/unknown master (no selectivity estimate available).
        if (slaveReported >= 0) {
            if (masterBound >= 0 && masterBound <= slaveReported) {
                return true;
            }
            if (slaveReported <= SMALL_BUILD_ROWS || (masterBound >= 0 && slaveReported <= masterBound / DECISIVE_RATIO)) {
                return false;
            }
            return isPlannedMasterBuilt;
        }
        // Tier 3: both inputs are filtered/unknown; use effective estimate where available, else upper bound.
        final long mMetric = effectiveMaster >= 0 ? effectiveMaster : masterBound;
        final long sMetric = effectiveSlave >= 0 ? effectiveSlave : slaveBound;
        if (mMetric >= 0 && sMetric >= 0) {
            if (mMetric < sMetric && (mMetric <= sMetric / DECISIVE_RATIO
                    || (mMetric <= SMALL_BUILD_ROWS && sMetric > LARGE_BOUND_ROWS))) {
                return true;
            }
            if (sMetric < mMetric && (sMetric <= mMetric / DECISIVE_RATIO
                    || (sMetric <= SMALL_BUILD_ROWS && mMetric > LARGE_BOUND_ROWS))) {
                return false;
            }
        }
        return isPlannedMasterBuilt;
    }

    static boolean needsFilterEstimate(long masterBound, long masterReported, long slaveReported, long slaveBound) {
        if (masterReported >= 0 && slaveReported >= 0) {
            return false;
        }
        if (masterReported >= 0) {
            if (masterReported <= TINY_EXACT_BUILD_ROWS) {
                return false;
            }
            return slaveBound < 0 || slaveBound > masterReported;
        }
        if (slaveReported >= 0) {
            if (slaveReported <= TINY_EXACT_BUILD_ROWS) {
                return false;
            }
            return masterBound < 0 || masterBound > slaveReported;
        }
        return true;
    }

    private static long clampToBound(long estimate, long bound) {
        return bound >= 0 ? Math.min(estimate, bound) : estimate;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, master), slave));
    }

    /**
     * The input of the segment that builds.
     */
    SegmentInput built() {
        return built;
    }

    /**
     * Whether the open execution builds the master.
     */
    @Override
    public boolean isMasterBuilt() {
        return isMasterBuilt;
    }

    /**
     * The input of the segment that probes, which owns both inputs.
     */
    SegmentInput probed() {
        return probed;
    }

    private void choose(BatchOpen open) {
        final long masterBound = master.get().rowBound();
        final long masterReported = master.get().preDynamicFilterReportedSize();
        final long slaveReported = slave.get().preDynamicFilterReportedSize();
        final long slaveBound = slave.get().rowBound();
        long masterEstimated = -1;
        long slaveEstimated = -1;
        if (needsFilterEstimate(masterBound, masterReported, slaveReported, slaveBound)) {
            final SqlExecutionContext ctx = open.getExecutionContext();
            if (masterReported < 0 && masterBound > SMALL_SAMPLE_MIN_ROWS) {
                masterEstimated = master.get().estimateFilteredRows(ctx);
            }
            if (slaveReported < 0 && slaveBound > SMALL_SAMPLE_MIN_ROWS) {
                slaveEstimated = slave.get().estimateFilteredRows(ctx);
            }
        }
        isMasterBuilt = chooseMasterBuilt(
                masterBound,
                masterReported,
                masterEstimated,
                slaveReported,
                slaveBound,
                slaveEstimated,
                isPlannedMasterBuilt
        );
        isChosen = true;
    }

    /**
     * The input that the execution gives one of the segments.
     */
    private final class Side extends EitherInput {
        private final BatchOpen.Step chooseStep = JoinSides.this::choose;
        private final boolean isBuilt;
        private final BatchOpen.Step openSlaveStep = this::openSlave;

        private Side(boolean isBuilt) {
            super(master, slave);
            this.isBuilt = isBuilt;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            if (!isBuilt) {
                isChosen = false;
                master.get().beginOpen(open);
                open.then(openSlaveStep);
                open.then(chooseStep);
            }
        }

        @Override
        public void close() {
            if (!isBuilt) {
                JoinSides.this.close();
            }
        }

        @Override
        public void finishRead() {
            if (!isBuilt) {
                master.get().finishRead();
                slave.get().finishRead();
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (isBuilt) {
                return failure;
            }
            isChosen = false;
            return slave.release(master.release(failure));
        }

        @Override
        public @Nullable Throwable releasePreparations(@Nullable Throwable failure) {
            return isBuilt ? failure : slave.releasePreparations(master.releasePreparations(failure));
        }

        @Override
        public Rows chosen() {
            return isMasterBuilt == isBuilt ? master : slave;
        }

        @Override
        protected boolean isChosen() {
            return JoinSides.this.isChosen;
        }

        private void openSlave(BatchOpen open) throws SqlException {
            slave.get().beginOpen(open);
        }
    }
}
