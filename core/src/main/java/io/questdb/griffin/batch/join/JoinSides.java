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
        // Tier 1: both inputs report exact pre-dynamic-filter sizes.
        if (masterReported >= 0 && slaveReported >= 0) {
            return isPlannedMasterBuilt ? masterReported <= slaveReported : masterReported < slaveReported;
        }
        // Tier 2: exact master vs filtered/unknown slave.
        if (masterReported >= 0) {
            if (slaveBound >= 0 && slaveBound <= masterReported) {
                return false;
            }
            if (masterReported <= SMALL_BUILD_ROWS || (slaveBound >= 0 && masterReported <= slaveBound / DECISIVE_RATIO)) {
                return true;
            }
            return isPlannedMasterBuilt;
        }
        // Tier 2: exact slave vs filtered/unknown master.
        if (slaveReported >= 0) {
            if (masterBound >= 0 && masterBound <= slaveReported) {
                return true;
            }
            if (slaveReported <= SMALL_BUILD_ROWS || (masterBound >= 0 && slaveReported <= masterBound / DECISIVE_RATIO)) {
                return false;
            }
            return isPlannedMasterBuilt;
        }
        // Tier 3: both inputs are filtered/unknown; flip only on a decisive bound gap.
        if (masterBound >= 0 && slaveBound >= 0) {
            if (masterBound < slaveBound && (masterBound <= slaveBound / DECISIVE_RATIO
                    || (masterBound <= SMALL_BUILD_ROWS && slaveBound > LARGE_BOUND_ROWS))) {
                return true;
            }
            if (slaveBound < masterBound && (slaveBound <= masterBound / DECISIVE_RATIO
                    || (slaveBound <= SMALL_BUILD_ROWS && masterBound > LARGE_BOUND_ROWS))) {
                return false;
            }
        }
        return isPlannedMasterBuilt;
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
        isMasterBuilt = chooseMasterBuilt(
                master.get().rowBound(),
                master.get().preDynamicFilterReportedSize(),
                slave.get().preDynamicFilterReportedSize(),
                slave.get().rowBound(),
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
