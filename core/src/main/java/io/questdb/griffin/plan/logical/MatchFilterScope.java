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
 * How often the factory of a hash join step evaluates the step's match filter, see {@link JoinInput#getMatchFilter},
 * which operator planning records, see {@link PlanToFactoryRules#matchFilterScope}. The filter of a step its keys
 * NULL-extend, see {@link JoinNullExtension#BY_KEYS}, that reads only one input and takes the same value for a row on
 * every evaluation, see {@link LogicalPlans#isOrderIndependent}, passes or fails each row of that input whatever row
 * of the other input it pairs it with, so the factory evaluates it once per row of that input.
 */
public enum MatchFilterScope {
    /**
     * Evaluates the filter on each pair of a master and a slave row the factory walks.
     */
    PER_PAIR,
    /**
     * Evaluates the filter once per master row, as the filter reads no slave column: a factory that probes the hashed
     * slave with the master tests each master row before it walks the slave rows of its key, and a RIGHT or FULL join
     * factory that hashes the master tests each master row on the first probe of its key, as
     * {@link #PER_SLAVE_ROW} tests the slave rows.
     */
    PER_MASTER_ROW,
    /**
     * Evaluates the filter once per slave row, as the filter reads no master column: a RIGHT or FULL join factory that
     * hashes the slave tests the rows of a key on the first probe of the key, keeps which rows passed and walks only
     * those on later probes, and one that hashes the master tests each slave row before it walks the master rows of
     * its key.
     */
    PER_SLAVE_ROW
}
