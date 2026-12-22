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
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;

/**
 * Conjuncts a caller adds to the WHERE clause of a source, which the binders place where they place the clause's own
 * conjuncts, ahead of them: PIVOT adds the IN of each of its FOR columns.
 */
interface WhereConjuncts {

    /**
     * Binds conjunct {@code index} over {@code output}, the output the WHERE clause filters, whose source
     * {@code alias} names.
     */
    BoundExpression bindConjunct(int index, OutputSchema output, CharSequence alias, SqlExecutionContext executionContext) throws SqlException;

    /**
     * The expression whose columns place conjunct {@code index}, as the columns of a WHERE conjunct place it.
     */
    ExpressionNode getConjunctColumns(int index);

    int getConjunctCount();

    /**
     * The clause the conjuncts come from, as an error about one of them names it.
     */
    CharSequence getConjunctOrigin();
}
