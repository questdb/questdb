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
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Single-driver counterpart to {@link JoinSides} for {@link BuildSide#SMALLER} joins: opens both input pipelines
 * directly without fan-out or driver segment wrapping, chooses the smaller input to build, and exposes the chosen
 * build and probe inputs as {@link BatchSource}s to {@link JoinBuild} and {@link JoinProbe}.
 */
final class SerialJoinSides implements PhysicalJoinBuild.SideChoice, QuietCloseable {
    private final BatchSource built = new Side(true);
    private final boolean isPlannedMasterBuilt;
    private final BatchPipeline master;
    private final BatchSource probed = new Side(false);
    private final BatchPipeline slave;
    private boolean isChosen;
    private boolean isMasterBuilt;
    private boolean isMasterOpen;
    private boolean isSlaveOpen;

    SerialJoinSides(BatchPipeline master, BatchPipeline slave, boolean isPlannedMasterBuilt) {
        this.master = master;
        this.slave = slave;
        this.isPlannedMasterBuilt = isPlannedMasterBuilt;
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
        isMasterBuilt = JoinSides.chooseMasterBuilt(master.rowBound(), slave.preDynamicFilterReportedSize(), isPlannedMasterBuilt);
        isChosen = true;
    }

    private void openSlave(BatchOpen open) throws SqlException {
        isSlaveOpen = true;
        slave.beginOpen(open);
    }

    private final class Side implements BatchSource {
        private final BatchOpen.Step chooseStep = SerialJoinSides.this::choose;
        private final boolean isBuilt;
        private final BatchOpen.Step openSlaveStep = SerialJoinSides.this::openSlave;

        private Side(boolean isBuilt) {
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
        public long calculateSize() {
            return chosen().calculateSize();
        }

        @Override
        public long calculateSizeForCount() {
            return chosen().calculateSizeForCount();
        }

        @Override
        public void close() {
            if (!isBuilt) {
                SerialJoinSides.this.close();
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
        public SymbolTable getSymbolTable(int columnIndex) {
            return chosen().getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasDeferredProjection() {
            return master.hasDeferredProjection() || slave.hasDeferredProjection();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return chosen().newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            return chosen().next();
        }

        @Override
        public @Nullable BatchView nextBuffered() {
            return chosen().nextBuffered();
        }

        @Override
        public void readEvidence(ExchangeEvidence sink) {
            if (!isBuilt) {
                if (isMasterOpen) {
                    master.readEvidence(sink);
                }
                if (isSlaveOpen) {
                    slave.readEvidence(sink);
                }
            }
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
        public void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
            if (isChosen) {
                chosen().collectUnbuiltProducedFilters(out);
            }
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
            return isChosen && chosen().hasUnreadyRuntimeFilter(candidates);
        }

        @Override
        public long preDynamicFilterReportedSize() {
            return chosen().preDynamicFilterReportedSize();
        }

        @Override
        public long reportedSize() {
            return chosen().reportedSize();
        }

        @Override
        public boolean retainsNativePages() {
            return isChosen ? chosen().retainsNativePages() : master.retainsNativePages() && slave.retainsNativePages();
        }

        @Override
        public long rowBound() {
            return chosen().rowBound();
        }

        @Override
        public void serveLongBatches() {
            if (!isBuilt) {
                master.serveLongBatches();
                slave.serveLongBatches();
            }
        }

        @Override
        public void setOutputRetained(boolean retained) {
            if (!isBuilt) {
                master.setOutputRetained(retained);
                slave.setOutputRetained(retained);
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

        private BatchPipeline chosen() {
            return isMasterBuilt == isBuilt ? master : slave;
        }
    }
}
