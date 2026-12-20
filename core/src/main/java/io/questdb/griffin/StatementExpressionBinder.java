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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.ConstantExpression;

/**
 * Binds a stand-alone expression of a statement, such as a partition predicate or an EXPIRE ROWS policy, over a
 * schema built from the metadata it is given. No plan is created.
 */
public interface StatementExpressionBinder {

    /**
     * Binds the expression, optimises its sub-queries and returns the function it instantiates, owned by the caller,
     * or null for no expression. What the binding prepared and the function did not adopt closes before this returns.
     */
    Function bindStatementExpression(ExpressionNode expression, RecordMetadata metadata, int preferredType, SqlExecutionContext executionContext)
            throws SqlException;

    /**
     * Binds the expression, as {@link #bindStatementExpression} does, and returns its type, or
     * {@link ColumnType#UNDEFINED} for no expression. The root binds as the overload it selects: an aggregate root
     * fails, since the statement evaluates the expression as an argument of a row filter, where an aggregate is
     * illegal, while a scalar call that shares its name with an aggregate binds as the scalar it is. Nothing
     * instantiates the bound expression; what its binding prepared closes before this returns.
     */
    int bindStatementExpressionType(ExpressionNode expression, RecordMetadata metadata, SqlExecutionContext executionContext)
            throws SqlException;

    /**
     * Binds the expression, as {@link #bindStatementExpression} does, and returns whether it binds to a constant NULL
     * of its type, see {@link ConstantExpression#isNull()}. Nothing instantiates the bound expression; what its binding
     * prepared closes before this returns.
     */
    boolean isNullStatementExpression(ExpressionNode expression, RecordMetadata metadata, SqlExecutionContext executionContext)
            throws SqlException;
}
