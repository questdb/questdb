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

/**
 * The hash table of an INNER hash join, which an earlier CROSS, nested loop LEFT, or implied-key
 * outer join consults to skip rows that the hash join drops anyway. For CROSS and nested loop LEFT
 * joins, SqlCodeGenerator connects the two only when every key column of the hash join reads the
 * master side of the join that consults it. For implied-key outer joins, SqlCodeGenerator connects
 * the two when every key column lies within the outer join's output columns: the cursor checks all
 * attached filters on candidate NULL-extended rows before scanning the opposite side, and gates
 * master-only filters (reading columns below the outer join's column split) before Phase 2 scans.
 */
public interface JoinKeyFilter {

    /**
     * Returns false when no row of the hash join's table has the key of the record. Returns true
     * while the table is not built yet, swapped, or closed.
     *
     * @param record the record of the join that consults the filter
     * @return false when the hash join cannot match any row with the record's key
     */
    boolean hasMatch(Record record);
}
