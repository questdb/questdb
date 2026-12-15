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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;

public interface TernaryFunction extends Function {

    default int childrenComplexity() {
        return Function.addComplexity(
                getLeft().getComplexity(),
                Function.addComplexity(getCenter().getComplexity(), getRight().getComplexity())
        );
    }

    @Override
    default void close() {
        final Throwable failure = Misc.freeBestEffort(Misc.freeBestEffort(null, getLeft()), getCenter());
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, getRight()));
    }

    @Override
    default void cursorClosed() {
        final Throwable failure = Function.cursorClosed(Function.cursorClosed(null, getLeft()), getCenter());
        CairoException.rethrowCleanupFailure(Function.cursorClosed(failure, getRight()));
    }

    Function getCenter();

    @Override
    default int getComplexity() {
        return Function.addComplexity(getOwnComplexity(), childrenComplexity());
    }

    @Override
    default int getOwnComplexity() {
        return UnaryFunction.defaultCompositeOwnComplexity(this);
    }

    Function getLeft();

    Function getRight();

    @Override
    default void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        getLeft().init(symbolTableSource, executionContext);
        getCenter().init(symbolTableSource, executionContext);
        getRight().init(symbolTableSource, executionContext);
    }

    @Override
    default boolean isConstant() {
        return getLeft().isConstant() && getCenter().isConstant() && getRight().isConstant();
    }

    @Override
    default boolean isNonDeterministic() {
        return getLeft().isNonDeterministic() || getCenter().isNonDeterministic() || getRight().isNonDeterministic();
    }

    @Override
    default boolean isRandom() {
        return getLeft().isRandom() || getCenter().isRandom() || getRight().isRandom();
    }

    // Within-execution stability composes independently of determinism: an arg may be
    // non-deterministic yet stable (bind variable, now()), or appear deterministic through
    // isNonDeterministic() yet be unstable (a cursor arg wrapping an rnd_* projection).
    @Override
    default boolean isStableWithinExecution() {
        return getLeft().isStableWithinExecution()
                && getCenter().isStableWithinExecution()
                && getRight().isStableWithinExecution();
    }

    @Override
    default boolean isRuntimeConstant() {
        final Function r = getRight();
        final boolean rrc = r.isRuntimeConstant();
        if (!rrc && !r.isConstant()) {
            return false;
        }
        final Function c = getCenter();
        final boolean crc = c.isRuntimeConstant();
        if (!crc && !c.isConstant()) {
            return false;
        }
        final Function l = getLeft();
        final boolean lrc = l.isRuntimeConstant();
        if (lrc) {
            return true;
        }
        return (rrc || crc) && l.isConstant();
    }

    @Override
    default boolean isThreadSafe() {
        return getLeft().isThreadSafe() && getCenter().isThreadSafe() && getRight().isThreadSafe();
    }

    @Override
    default void offerStateTo(Function that) {
        if (that instanceof TernaryFunction other) {
            getLeft().offerStateTo(other.getLeft());
            getCenter().offerStateTo(other.getCenter());
            getRight().offerStateTo(other.getRight());
        }
    }

    @Override
    default void releaseOversizedBuffers(long maxBytes) {
        getLeft().releaseOversizedBuffers(maxBytes);
        getCenter().releaseOversizedBuffers(maxBytes);
        getRight().releaseOversizedBuffers(maxBytes);
    }

    @Override
    default boolean shouldMemoize() {
        return getLeft().shouldMemoize() || getCenter().shouldMemoize() || getRight().shouldMemoize();
    }

    @Override
    default boolean supportsParallelism() {
        return getLeft().supportsParallelism() && getCenter().supportsParallelism() && getRight().supportsParallelism();
    }

    @Override
    default boolean supportsRandomAccess() {
        return getLeft().supportsRandomAccess() && getRight().supportsRandomAccess() && getCenter().supportsRandomAccess();
    }

    @Override
    default void toPlan(PlanSink sink) {
        sink.val(getName()).val('(').val(getLeft()).val(',').val(getCenter()).val(',').val(getRight()).val(')');
    }

    @Override
    default void toTop() {
        getLeft().toTop();
        getCenter().toTop();
        getRight().toTop();
    }
}
