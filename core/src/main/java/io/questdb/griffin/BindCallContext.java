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

import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;

/**
 * Provides bind-time expression pools, execution context, and overload lookup to
 * {@link FunctionFactory#resolveResultType}, {@link FunctionFactory#bindCall},
 * {@link FunctionFactory#getGroupByFlags}, and {@link FunctionFactory#bindWindow}
 * without constructing executable {@link io.questdb.cairo.sql.Function} instances.
 */
public interface BindCallContext {
    /**
     * Returns the current execution context (bind variable service, engine, security context).
     */
    SqlExecutionContext getExecutionContext();

    /**
     * Returns the function resolver for cast and equality overload checks (for example, in CASE/SWITCH).
     */
    FunctionResolver getFunctionResolver();

    /**
     * Returns a reusable scratch {@link IntList} owned by the binder for type resolution.
     */
    IntList getScratchArgTypes();

    /**
     * Returns true when an equality overload exists for {@code (leftType, rightType)} (used by SWITCH).
     */
    boolean hasEqualityOverload(int leftType, int rightType);

    /**
     * Returns true when {@code expression} reads a SYMBOL column backed by a static symbol table.
     */
    boolean isSymbolTableStatic(BoundExpression expression);

    /**
     * Returns a pooled {@link ConstantExpression} for a simplified or folded result.
     */
    ConstantExpression nextConstant();

    /**
     * Returns the typed NULL {@link ConstantExpression} for {@code columnType} at {@code position}.
     */
    default ConstantExpression nullConstant(int columnType, int position) {
        return nextConstant().ofNullOfType(columnType, position);
    }
}
