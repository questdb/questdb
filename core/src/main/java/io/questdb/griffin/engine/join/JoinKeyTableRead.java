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

package io.questdb.griffin.engine.join;

import io.questdb.griffin.plan.logical.JoinInput;

/**
 * How an outer hash join reads the key table of a later INNER join, see {@link JoinInput#getKeyTableStep}: the keys of
 * the INNER join read nothing but columns of the outer join, so a row the outer join might NULL-extend has the key the
 * INNER join looks up for it. They read key columns of the outer join, and columns of its master alone beside them when
 * {@code isPerMasterRow} holds, or of its slave alone when {@code isPerSlaveRow} does. Every row of one key chain then
 * has one key in the table for a row of that input that probes the outer join. Both hold when they read nothing but key
 * columns: every row the outer join NULL-extends by its ON residual then has the key of a NULL record.
 */
public record JoinKeyTableRead(JoinKeyTable table, boolean isPerMasterRow, boolean isPerSlaveRow) {
}
