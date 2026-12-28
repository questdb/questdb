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
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.Subquery;
import org.jetbrains.annotations.Nullable;

/**
 * Compiles the sub-queries of the statement that binds now: binding hands it each sub-query an expression reads, and
 * instantiation hands it each bound sub-query a function reads.
 */
public interface SubqueryCompiler {

    /**
     * Binds a sub-query of the query binding now with the scope one depth deeper and returns it. The statement
     * optimises it, in the order binding finished, before the statement itself.
     * <p>
     * A name that a sub-query which the WHERE clause of a block reads as a value does not define may read a column of
     * {@code correlationScope}, the block's inputs, or of a scope the block reads outer columns from; the scope is null
     * for any other sub-query. A sub-query that reads such a column is correlated, see {@link Subquery#isCorrelated}: the
     * statement does not optimise it on its own, since the block joins its plan as a dependent step.
     */
    Subquery bindSubquery(QueryModel model, int position, @Nullable OutputSchema correlationScope, SqlExecutionContext executionContext)
            throws SqlException;

    /**
     * Binds the sub-query argument of a table function, optimises and authorizes it after the sub-queries it contains,
     * and plans its access paths, once per statement: for a sub-query the statement compiled already, it returns the
     * existing one. Binding reads none of its rows, so its scans bind as those of the statement's other sub-queries
     * do, see {@link io.questdb.griffin.bind.SqlBinder#enterConsumedSubquery}. A statement that records a view or a
     * live view checks what each of them reads, as it checks the reads of its other sub-queries.
     */
    Subquery compileSubquery(QueryModel model, int position, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Compiles a sub-query whose rows binding consumes, such as a PIVOT IN sub-query, as {@link #compileSubquery}
     * does, but in consumed mode, see {@link io.questdb.griffin.bind.SqlBinder#enterConsumedSubquery}, and generates
     * it; the caller owns the factory. For a sub-query the statement compiled already, it generates the existing plan
     * again. A statement that records a view or a live view checks what the sub-query and the sub-queries it contains
     * read, as {@link #compileSubquery} does, although binding opens the cursor of the sub-query: the open checks only
     * what the optimised plan still reads.
     */
    RecordCursorFactory compileSubqueryFactory(QueryModel model, int position, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Removes a bound uncorrelated sub-query from the statement's standalone sub-query list when the enclosing block
     * joins its plan directly as a SEMI or ANTI step instead of reading it as a value sub-query.
     */
    void detachSubquery(Subquery subquery);

    /**
     * Generates a new, owned factory of an optimised sub-query.
     */
    RecordCursorFactory generateSubquery(Subquery subquery, SqlExecutionContext executionContext) throws SqlException;
}
