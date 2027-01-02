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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.EitherSource;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Single-driver counterpart to {@link JoinSides} for {@link BuildSide#SMALLER} joins: opens both input pipelines
 * directly without fan-out or driver segment wrapping, chooses the smaller input to build, and exposes the chosen
 * build and probe inputs as {@link BatchSource}s to {@link JoinBuild} and {@link JoinProbe}.
 */
final class SerialJoinSides implements PhysicalJoinBuild.SideChoice, QuietCloseable {
    private final BatchSource built;
    private final boolean isPlannedMasterBuilt;
    private final BatchPipeline master;
    private final BatchSource probed;
    private final BatchPipeline slave;
    private boolean isChosen;
    private boolean isMasterBuilt;
    private boolean isMasterOpen;
    private boolean isSlaveOpen;

    SerialJoinSides(BatchPipeline master, BatchPipeline slave, boolean isPlannedMasterBuilt) {
        this.master = master;
        this.slave = slave;
        this.isPlannedMasterBuilt = isPlannedMasterBuilt;
        this.built = new Side(true);
        this.probed = new Side(false);
    }

    BatchSource built() {
        return built;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, master), slave));
    }

    @Override
    public boolean isMasterBuilt() {
        return isMasterBuilt;
    }

    BatchSource probed() {
        return probed;
    }

    private void choose(BatchOpen open) {
        final long masterBound = master.rowBound();
        final long masterReported = master.preDynamicFilterReportedSize();
        final long slaveReported = slave.preDynamicFilterReportedSize();
        final long slaveBound = slave.rowBound();
        long masterEstimated = -1;
        long slaveEstimated = -1;
        if (JoinSides.needsFilterEstimate(masterBound, masterReported, slaveReported, slaveBound)) {
            final SqlExecutionContext ctx = open.getExecutionContext();
            if (masterReported < 0 && masterBound > JoinSides.SMALL_SAMPLE_MIN_ROWS) {
                masterEstimated = master.estimateFilteredRows(ctx);
            }
            if (slaveReported < 0 && slaveBound > JoinSides.SMALL_SAMPLE_MIN_ROWS) {
                slaveEstimated = slave.estimateFilteredRows(ctx);
            }
        }
        isMasterBuilt = JoinSides.chooseMasterBuilt(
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

    private void openSlave(BatchOpen open) throws SqlException {
        isSlaveOpen = true;
        slave.beginOpen(open);
    }

    private final class Side extends EitherSource {
        private final BatchOpen.Step chooseStep = SerialJoinSides.this::choose;
        private final boolean isBuilt;
        private final BatchOpen.Step openSlaveStep = SerialJoinSides.this::openSlave;

        private Side(boolean isBuilt) {
            super(master, slave);
            this.isBuilt = isBuilt;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            if (!isBuilt) {
                isChosen = false;
                isMasterOpen = true;
                master.beginOpen(open);
                open.then(openSlaveStep);
                open.then(chooseStep);
            }
        }

        @Override
        public void close() {
            if (!isBuilt) {
                SerialJoinSides.this.close();
            }
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            if (isChosen) {
                chosen().collectUnbuiltProducedFilters(out);
            }
        }

        @Override
        public void demand(long rows, long enoughRows) {
            if (isChosen) {
                chosen().demand(rows, enoughRows);
            }
        }

        @Override
        public void finishRead() {
            if (!isBuilt) {
                if (isMasterOpen) {
                    master.finishRead();
                }
                if (isSlaveOpen) {
                    slave.finishRead();
                }
            }
        }

        @Override
        public int getScanDirection() {
            return RecordCursorFactory.SCAN_DIRECTION_OTHER;
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return isChosen && chosen().hasUnreadyRuntimeFilter(candidates);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (isBuilt) {
                return failure;
            }
            isChosen = false;
            if (isSlaveOpen) {
                isSlaveOpen = false;
                failure = BatchSource.releaseSafely(slave, failure);
            }
            if (isMasterOpen) {
                isMasterOpen = false;
                failure = BatchSource.releaseSafely(master, failure);
            }
            return failure;
        }

        @Override
        public void serveLongBatches() {
            if (!isBuilt) {
                super.serveLongBatches();
            }
        }

        @Override
        public void setOutputRetained(boolean retained) {
            if (!isBuilt) {
                super.setOutputRetained(retained);
            }
        }

        @Override
        public void stop() {
            if (isBuilt) {
                if (isChosen) {
                    chosen().stop();
                }
                return;
            }
            if (isMasterOpen) {
                master.stop();
            }
            if (isSlaveOpen) {
                slave.stop();
            }
        }

        @Override
        protected BatchSource chosen() {
            return isMasterBuilt == isBuilt ? master : slave;
        }

        @Override
        protected boolean isChosen() {
            return isChosen;
        }
    }
}
