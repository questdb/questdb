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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.sql.TableRowCountProbe;
import org.jetbrains.annotations.Nullable;

/**
 * Picks the input a light INNER hash join of two inputs hashes from the row counts of the tables that bound them.
 * Operator planning applies the rule to the row counts the compile reads, and the join applies it again to the row
 * counts its scans open with, see {@link #chooseAtExecution}, so a factory kept across executions hashes the input a
 * new compile would, however the tables have grown or shrunk since.
 * <p>
 * The row bound of an input is the row count of the table its {@link PhysicalProperties#rowBoundScan} reads, capped by
 * the LIMITs of constant bounds along the way, see {@link PhysicalProperties#rowBoundLimit}, or that cap alone where
 * no table bounds the input. Its row floor is its bound where the table's row count gives the input's rows, see
 * {@link PhysicalProperties#rowCountScan}, and 0 elsewhere. The rule hashes the slave when its bound is no larger than
 * the master's floor, else the master when its bound is no larger than the slave's floor, provided that every LIMIT
 * whose count only execution knows that bounds the other input bounds the hashed one too, see
 * {@link PhysicalProperties#hasRuntimeLimitsOf}. Otherwise it leaves the choice to the sizes the cursors report,
 * {@link BuildSide#SMALLER}.
 */
public final class BuildSideRule {
    private final boolean isMasterCounted;
    private final boolean isMasterLimitedLikeSlave;
    private final boolean isSlaveCounted;
    private final boolean isSlaveLimitedLikeMaster;
    private final long masterLimit;
    private final @Nullable TableRowCountProbe masterRowCount;
    private final long slaveLimit;
    private final @Nullable TableRowCountProbe slaveRowCount;

    /**
     * @param masterRowCount           the probe of the scan whose table bounds the master's rows, null when none does
     * @param masterLimit              the fewest rows the LIMITs of constant bounds allow the master,
     *                                 {@link Long#MAX_VALUE} for none
     * @param isMasterCounted          whether the row count of that table, so capped, gives the master's rows
     * @param isMasterLimitedLikeSlave whether every LIMIT whose count only execution knows that bounds the slave
     *                                 bounds the master too
     */
    public BuildSideRule(
            @Nullable TableRowCountProbe masterRowCount,
            long masterLimit,
            boolean isMasterCounted,
            boolean isMasterLimitedLikeSlave,
            @Nullable TableRowCountProbe slaveRowCount,
            long slaveLimit,
            boolean isSlaveCounted,
            boolean isSlaveLimitedLikeMaster
    ) {
        assert masterRowCount != null || masterLimit < Long.MAX_VALUE && !isMasterCounted : "master has no row bound";
        assert slaveRowCount != null || slaveLimit < Long.MAX_VALUE && !isSlaveCounted : "slave has no row bound";
        this.masterRowCount = masterRowCount;
        this.masterLimit = masterLimit;
        this.isMasterCounted = isMasterCounted;
        this.isMasterLimitedLikeSlave = isMasterLimitedLikeSlave;
        this.slaveRowCount = slaveRowCount;
        this.slaveLimit = slaveLimit;
        this.isSlaveCounted = isSlaveCounted;
        this.isSlaveLimitedLikeMaster = isSlaveLimitedLikeMaster;
    }

    /**
     * The input to hash when the tables that bound the master and the slave hold {@code masterTableRows} and
     * {@code slaveTableRows} rows: {@link BuildSide#SLAVE}, {@link BuildSide#MASTER}, or {@link BuildSide#SMALLER} when
     * neither input is proven never to hold more rows than the other. A row count of an input no table bounds is
     * ignored.
     */
    public BuildSide choose(long masterTableRows, long slaveTableRows) {
        final long masterBound = masterRowCount != null ? Math.min(masterTableRows, masterLimit) : masterLimit;
        final long slaveBound = slaveRowCount != null ? Math.min(slaveTableRows, slaveLimit) : slaveLimit;
        if (isSlaveLimitedLikeMaster && slaveBound <= (isMasterCounted ? masterBound : 0)) {
            return BuildSide.SLAVE;
        }
        if (isMasterLimitedLikeSlave && masterBound <= (isSlaveCounted ? slaveBound : 0)) {
            return BuildSide.MASTER;
        }
        return BuildSide.SMALLER;
    }

    /**
     * The input to hash from the row counts the scans of the bounding tables opened with, see {@link #choose}, once the
     * join has opened both inputs. A scan that has not opened leaves its input without a row bound, so the choice falls
     * to the sizes the cursors report, {@link BuildSide#SMALLER}, as a compile without that bound would leave it: an
     * input the generator replaced with an empty one opens no scan.
     */
    public BuildSide chooseAtExecution() {
        final long masterTableRows = masterRowCount != null ? masterRowCount.getRowCount() : 0;
        final long slaveTableRows = slaveRowCount != null ? slaveRowCount.getRowCount() : 0;
        if (masterTableRows < 0 || slaveTableRows < 0) {
            return BuildSide.SMALLER;
        }
        return choose(masterTableRows, slaveTableRows);
    }
}
