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

/**
 * Which input of a hash join, its master or its slave, the operator hashes; it probes the hash with the other one.
 * An outer join hashes the input it NULL-extends. Where the row counts of the tables that bound its two inputs decide
 * the input a light INNER hash join hashes, the join picks it again at each cursor open, see {@link BuildSideRule}.
 */
public enum BuildSide {
    /**
     * The slave, with the master fixed as the input that drives the light INNER hash join, so it emits rows in the
     * master's order, which a consumer of the join reads.
     */
    FIXED_MASTER,
    /**
     * The master, which the light INNER hash join reads back by row id while it streams the slave, so it emits rows in
     * the slave's order: operator planning hashes it when it never holds more rows than the slave, or when the slave
     * has a column no copy holds and finds no random access, of its own or from a copy, as no other hash join carries
     * such a slave.
     */
    MASTER,
    SLAVE,
    /**
     * The input that holds fewer rows. Where both cursors report their sizes when the light hash join opens, the input
     * whose cursor reports fewer, and the slave when both report as many. Where one cursor cannot tell, such as that
     * of a filter, the join hashes that input until it holds more rows than the other cursor reported, and then hashes
     * the other input instead and probes it with the rows it read, by their row ids, before it reads on. A consumer
     * that may stop early reads less of the master when the join streams it, so under such a consumer the join hashes
     * the slave when the master cannot tell. A LIMIT whose bounds only execution knows may keep the first rows at one
     * execution and the last ones at the next, so operator planning fixes the master of the steps it reads instead, and
     * every bound slices the rows of one order. Where neither can tell, the slave. Operator planning records it only
     * over a master that supports random access.
     */
    SMALLER;

    /**
     * The input to hash so that the hash holds the fewer rows, {@code tie} when both inputs hold as many rows, and
     * {@link #SMALLER} when either row count is unknown, -1.
     */
    public static BuildSide smaller(long masterRows, long slaveRows, BuildSide tie) {
        if (masterRows < 0 || slaveRows < 0) {
            return SMALLER;
        }
        return masterRows < slaveRows ? MASTER : masterRows > slaveRows ? SLAVE : tie;
    }
}
