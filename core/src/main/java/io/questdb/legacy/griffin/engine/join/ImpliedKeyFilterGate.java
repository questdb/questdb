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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.sql.Record;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Samples master-only {@link JoinKeyFilter}s before Phase 2 of an implied-key outer join.
 * Stops probing on every master row when the drop rate does not amortize the extra lookups
 * against the slave's average bucket size, and re-arms if a long Phase 2 chain later encounters
 * a master row that a filter drops.
 */
final class ImpliedKeyFilterGate {
    static final int CHAIN_STEP_RECHECK = 16;
    private long avgBucketSize = 1L;
    private int checks;
    private int drops;
    private boolean isActive;

    static boolean matchesAll(ObjList<JoinKeyFilter> filters, Record record) {
        for (int i = 0, n = filters.size(); i < n; i++) {
            if (!filters.getQuick(i).hasMatch(record)) {
                return false;
            }
        }
        return true;
    }

    boolean isActive() {
        return isActive;
    }

    boolean isRowDropped(ObjList<JoinKeyFilter> filters, Record record) {
        if (!isActive) {
            return false;
        }
        final boolean dropped = !matchesAll(filters, record);
        if (dropped) {
            drops++;
        }
        if (++checks == JoinKeyFilterGate.SAMPLE_SIZE) {
            isActive = drops * (2L + avgBucketSize) >= 2L * JoinKeyFilterGate.SAMPLE_SIZE * filters.size();
            checks = 0;
            drops = 0;
        }
        return dropped;
    }

    // Consulted once when a Phase 2 chain reaches CHAIN_STEP_RECHECK while the pre-probe gate is off.
    // Re-arms the gate when a dropped row is encountered so subsequent skewed master rows skip Phase 2.
    boolean isRowDroppedOnLongChain(ObjList<JoinKeyFilter> filters, Record record) {
        if (matchesAll(filters, record)) {
            return false;
        }
        isActive = true;
        checks = 0;
        drops = 0;
        return true;
    }

    void reset(@Nullable ObjList<JoinKeyFilter> filters) {
        isActive = filters != null;
        checks = 0;
        drops = 0;
    }

    void setBucketStats(long slaveRowCount, long bucketCount) {
        this.avgBucketSize = bucketCount > 0 ? Math.max(1L, slaveRowCount / bucketCount) : 1L;
    }
}
