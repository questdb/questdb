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
 * The rows of a read that a guard over runtime constants gates, see {@link GuardedFilterFunctionFactory}: those of the
 * first read, which applies its filter, where the guard says so, and those of the second, which reads the input without
 * it, otherwise. The open evaluates the guard and opens the read it chooses alone. The input owns both and the guard.
 */
final class GuardedInput extends EitherInput {
    private final BatchOpen.Step evaluateGuardStep = this::evaluateGuard;
    private final Function guard;
    private final boolean isGuardWaiting;
    private final BatchOpen.Step openChosenStep = this::openChosen;
    private boolean isChosenOpen;
    private boolean isFilterApplied;
    private boolean isGuardOpen;

    /**
     * Takes the reads, which as many drivers put out, and {@code guard}, which reads no column. {@code isGuardWaiting}:
     * the guard can wait for WAL progress.
     */
    GuardedInput(SegmentRows filtered, SegmentRows unfiltered, Function guard, boolean isGuardWaiting) {
        super(new Rows(filtered), new Rows(unfiltered));
        this.guard = guard;
        this.isGuardWaiting = isGuardWaiting;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (isGuardWaiting) {
            open.await(evaluateGuardStep);
        } else {
            evaluateGuard(open);
        }
        open.then(openChosenStep);
    }

    @Override
    public void close() {
        Throwable failure = releaseGuard(null);
        failure = Misc.freeBestEffort(failure, guard);
        failure = Misc.freeBestEffort(failure, first);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, second));
    }

    @Override
    public void finishRead() {
        chosen().get().finishRead();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseGuard(failure);
        if (!isChosenOpen) {
            return failure;
        }
        isChosenOpen = false;
        return chosen().release(failure);
    }

    @Override
    public @Nullable Throwable releasePreparations(@Nullable Throwable failure) {
        return isChosenOpen ? chosen().releasePreparations(failure) : failure;
    }

    @Override
    public Rows chosen() {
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
        chosen().get().beginOpen(open);
    }

    private @Nullable Throwable releaseGuard(@Nullable Throwable failure) {
        if (isGuardOpen) {
            isGuardOpen = false;
            return Function.cursorClosed(failure, guard);
        }
        return failure;
    }
}
