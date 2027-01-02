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
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Lets every row pass, or none: by a predicate that the plan proves has one value for the execution, which the gate
 * evaluates once. A gate whose predicate can wait for WAL progress evaluates it when the first row is due, any other as
 * it opens. A driver segment evaluates its gates before its drivers read a row, so that they cost the rows nothing; in a
 * pipeline on one thread a {@link BatchGate} does.
 */
final class Gate implements SegmentPreparation, QuietCloseable {
    private final Function predicate;
    private final BatchOpen.Step startStep = this::start;
    private final boolean waitsForWal;
    private boolean isEvaluated;
    private boolean isPassable;
    private boolean isPredicateStarted;

    /**
     * Takes {@code predicate}, which reads no column.
     */
    Gate(Function predicate, boolean waitsForWal) {
        this.predicate = predicate;
        this.waitsForWal = waitsForWal;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), predicate));
    }

    @Override
    public boolean isPassable() {
        return isPassable;
    }

    @Override
    public void open(BatchOpen open) throws SqlException {
        isEvaluated = false;
        isPassable = false;
        if (waitsForWal) {
            open.await(startStep);
        } else {
            start(open);
            pass();
        }
    }

    @Override
    public boolean prepare(Host host) {
        return pass();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        isEvaluated = false;
        isPassable = false;
        if (isPredicateStarted) {
            isPredicateStarted = false;
            return Function.cursorClosed(failure, predicate);
        }
        return failure;
    }

    /**
     * Whether the gate told already that it lets no row pass.
     */
    boolean isClosed() {
        return isEvaluated && !isPassable;
    }

    /**
     * Whether the gate lets the rows pass. The first call evaluates the predicate, unless the open did, and may return with
     * saved state after registering a task wait; the next call goes on.
     */
    boolean pass() {
        if (!isEvaluated) {
            isPassable = predicate.getBool(null);
            isEvaluated = true;
        }
        return isPassable;
    }

    /**
     * Whether the predicate can wait for WAL progress, so that the open does not evaluate it.
     */
    boolean waitsForWal() {
        return waitsForWal;
    }

    private void start(BatchOpen open) throws SqlException {
        isPredicateStarted = true;
        predicate.init(null, open.getExecutionContext());
    }
}
