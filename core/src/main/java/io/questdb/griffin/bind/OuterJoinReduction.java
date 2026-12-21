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


package io.questdb.griffin.bind;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.std.ObjList;

/**
 * Decides which LEFT, RIGHT and FULL inputs of a bound join run as the join that another spelling states, because a
 * filter after them drops every row they NULL-extend on a side: WHERE, an INNER ON clause, or the ON clause of an
 * outer input that a later filter reduces in turn. Binding then binds the join again with those types, so that the
 * join graph keys and filters the join as it does that spelling. The optimiser supplies the decision, see
 * {@code SqlOptimiser#getOuterJoinReduction}.
 */
public interface OuterJoinReduction {

    /**
     * Writes to {@code types} the join type of each input of {@code join} in written order, which binding collected
     * into {@code graph}: the type the reduction leaves it, or the one it has. Changes nothing in the join or the
     * graph. Returns whether any type differs from the one the join has.
     */
    boolean reduce(JoinPlan join, JoinGraph graph, ObjList<JoinKind> types, SqlExecutionContext executionContext) throws SqlException;
}
