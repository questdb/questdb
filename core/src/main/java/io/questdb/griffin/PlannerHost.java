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

package io.questdb.griffin;

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.Subquery;

/**
 * The steps of planning that the compiler owning a {@link QueryPlanner} keeps, because an edition overrides them.
 */
interface PlannerHost {

    /**
     * Authorizes the columns one bound, optimised query level reads, see
     * {@link SqlCompilerImpl#authorizeColumnAccess}.
     */
    void authorizeColumnAccess(SqlExecutionContext executionContext, LogicalPlan root) throws SqlException;

    /**
     * Receives the plan of a statement before the batch engine generates it, see {@link SqlCompilerImpl#beforeGeneration}.
     */
    void beforeGeneration(LogicalPlan root, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Generates the plan of a sub-query whose rows binding consumes, see {@link SqlCompilerImpl#generateSelectOneShot}.
     */
    RecordCursorFactory generateSelectOneShot(QueryModel queryModel, Subquery subquery, SqlExecutionContext executionContext)
            throws SqlException;
}
