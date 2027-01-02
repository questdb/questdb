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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * Single-driver source for a guarded read: evaluates the guard at open and delegates directly to the chosen
 * {@link BatchSource} without fan-out or driver segment wrapping.
 */
final class GuardedSource extends EitherSource {
    private final BatchOpen.Step evaluateGuard = this::evaluateGuard;
    private final Function guard;
    private final boolean isGuardWaiting;
    private final BatchOpen.Step openChosen = this::openChosen;
    private boolean isFilterApplied;
    private boolean isGuardOpen;

    GuardedSource(BatchSource filtered, BatchSource unfiltered, Function guard, boolean isGuardWaiting) {
        super(filtered, unfiltered);
        this.guard = guard;
        this.isGuardWaiting = isGuardWaiting;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (isGuardWaiting) {
            open.await(evaluateGuard);
        } else {
            evaluateGuard(open);
        }
        open.then(openChosen);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, guard);
        CairoException.rethrowCleanupFailure(closeSources(failure));
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return super.release(releaseGuard(failure));
    }

    @Override
    protected BatchSource chosen() {
        return isFilterApplied ? first : second;
    }

    private void evaluateGuard(BatchOpen open) throws SqlException {
        isGuardOpen = true;
        try {
            isFilterApplied = GuardedFilterFunctionFactory.isFilterApplied(guard, open.getExecutionContext());
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable th) {
            isGuardOpen = false;
            throw th;
        }
        isGuardOpen = false;
    }

    private void openChosen(BatchOpen open) throws SqlException {
        isChosenOpen = true;
        chosen().beginOpen(open);
    }

    private @Nullable Throwable releaseGuard(@Nullable Throwable failure) {
        if (isGuardOpen) {
            isGuardOpen = false;
            return Function.cursorClosed(failure, guard);
        }
        return failure;
    }
}
