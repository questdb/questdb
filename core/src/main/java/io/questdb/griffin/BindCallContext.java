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
import io.questdb.griffin.plan.logical.ConstantValue;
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
     * Collects any live or {@code IN ALL}-folded column dependencies of {@code source} onto {@code target} during a
     * view definition compile (for example when a {@link FunctionFactory#bindCall} short-circuit drops one sibling
     * argument while another sibling remains live under override).
     */
    default void collectInAllFoldedColumns(BoundExpression target, BoundExpression source) {
    }

    /**
     * Marks that a simplification returned from {@link FunctionFactory#bindCall} (when returning one of the existing
     * arguments) depended on an {@code IN ALL}-folded value or dropped an {@code IN ALL}-folded neutral constant
     * carrying folded column dependencies, so the binder must preserve those dropped sibling column dependencies.
     */
    default void markInAllFoldedDecision() {
    }

    /**
     * Marks that a new {@code IN ALL}-folded constant returned from {@link FunctionFactory#bindCall} changes value
     * when {@code IN ALL} is overridden (so enclosing predicates must treat the constant as {@code IN ALL}-folded),
     * while the call's own un-folded sibling arguments stay dead and must not be lent by the binder.
     */
    default void markInAllFoldedValueOnly() {
    }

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

    /**
     * Reads into {@code sink} the value of {@code expression}, a constant of an array or BINARY type that the binder
     * holds as a call because a {@link ConstantExpression} holds no such value, see {@link ConstantValue}: the binder
     * builds the function code generation builds for the expression, reads it and closes it, so it fails where building
     * or reading the function fails. Returns false when it reads no value, and reads none of an expression that reads a
     * column, a bind variable or a sub-query, even one the binder finds constant.
     */
    boolean readConstantValue(BoundExpression expression, ConstantValue sink) throws SqlException;
}
