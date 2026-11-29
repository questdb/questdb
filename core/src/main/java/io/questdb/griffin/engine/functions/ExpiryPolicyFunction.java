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

package io.questdb.griffin.engine.functions;

/**
 * A function that evaluates a TICK expression, which a read of a table evaluates differently where
 * the expression is part of the EXPIRE ROWS policy of the table, see
 * {@link io.questdb.griffin.model.ExpressionNode#isExpiryPolicy}. Every read of the table evaluates
 * the policy as its keep-filter, and the reader can change neither the policy nor the rows of the
 * table, so the policy does not fail the read for the time of the read or for a row: a range of the
 * policy that starts after it ends at the time of the read adds no interval, and a row value of the
 * policy, or a value that it computes as the read runs, that does not parse acts as null, as where
 * {@link io.questdb.griffin.model.IntervalUtils#isTickEvaluationLenient} holds. A literal of the
 * policy still fails the read on more intervals than the limit, as the statement that set the policy
 * checked it against the limit.
 * <p>
 * {@link io.questdb.griffin.FunctionParser} marks the functions that it creates from the nodes of a
 * policy, and the code that compiles a TICK literal of a policy by other means marks the expression.
 */
public interface ExpiryPolicyFunction {

    /**
     * Marks the function as part of the EXPIRE ROWS policy of a table, or not, before it first
     * initializes.
     */
    void setExpiryPolicy(boolean isExpiryPolicy);
}
