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

import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;

public interface UnaryFunction extends Function {

    /**
     * Computes default per-node own complexity for a composite function, charging
     * {@link Function#COMPLEXITY_STRING_OP} for variable-length value producers
     * ({@link StrFunction}, {@link VarcharFunction}, {@link BinFunction}, {@link ArrayFunction})
     * so newly added allocating/copying functions are fail-closed for DIRECT scan pruning and
     * sort-key materialization. Zero-copy passthroughs ({@code CASE}, {@code COALESCE},
     * {@code NULLIF}, memoizers) override {@link #getOwnComplexity()} accordingly.
     */
    static int defaultCompositeOwnComplexity(Function function) {
        if (function instanceof StrFunction
                || function instanceof VarcharFunction
                || function instanceof BinFunction
                || function instanceof ArrayFunction) {
            return Function.COMPLEXITY_STRING_OP;
        }
        return Function.COMPLEXITY_NONE;
    }

    default int childrenComplexity() {
        return getArg().getComplexity();
    }

    @Override
    default void close() {
        getArg().close();
    }

    @Override
    default void cursorClosed() {
        getArg().cursorClosed();
    }

    /**
     * Returns the single argument of this unary function.
     *
     * @return the function argument
     */
    Function getArg();

    @Override
    default int getComplexity() {
        return Function.addComplexity(getOwnComplexity(), childrenComplexity());
    }

    @Override
    default int getOwnComplexity() {
        return defaultCompositeOwnComplexity(this);
    }

    @Override
    default void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        getArg().init(symbolTableSource, executionContext);
    }

    @Override
    default boolean isConstant() {
        return getArg().isConstant();
    }

    @Override
    default boolean isEquivalentTo(Function other) {
        if (other == this) {
            return true;
        }
        if (other != null && getClass() == other.getClass()) {
            final UnaryFunction that = (UnaryFunction) other;
            return getArg().isEquivalentTo(that.getArg());
        }
        return false;
    }

    @Override
    default boolean isNonDeterministic() {
        return getArg().isNonDeterministic();
    }

    @Override
    default boolean isRandom() {
        return getArg().isRandom();
    }

    // Within-execution stability composes independently of determinism: an arg may be
    // non-deterministic yet stable (bind variable, now()), or appear deterministic through
    // isNonDeterministic() yet be unstable (a cursor arg wrapping an rnd_* projection).
    // Deriving this from !isNonDeterministic() would get both cases wrong.
    @Override
    default boolean isStableWithinExecution() {
        return getArg().isStableWithinExecution();
    }

    @Override
    default boolean isRuntimeConstant() {
        return getArg().isRuntimeConstant();
    }

    @Override
    default boolean isThreadSafe() {
        return getArg().isThreadSafe();
    }

    @Override
    default void offerStateTo(Function that) {
        if (that instanceof UnaryFunction other) {
            getArg().offerStateTo(other.getArg());
        }
    }

    @Override
    default boolean shouldMemoize() {
        return getArg().shouldMemoize();
    }

    @Override
    default boolean supportsParallelism() {
        return getArg().supportsParallelism();
    }

    @Override
    default boolean supportsRandomAccess() {
        return getArg().supportsRandomAccess();
    }

    @Override
    default void toPlan(PlanSink sink) {
        if (isOperator()) {
            sink.val(getName()).val(getArg());
        } else {
            sink.val(getName()).val('(').val(getArg()).val(')');
        }
    }

    @Override
    default void toTop() {
        getArg().toTop();
    }
}
