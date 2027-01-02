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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Cursor-scoped arguments whose values a table function copies at open. They stay open from {@link #open} until
 * {@link #close}, which closes the functions an open initialized.
 */
public final class TableFunctionArguments implements QuietCloseable {
    private static final QuietCloseable KEPT_OPEN = () -> {
    };
    private final ObjList<Function> functions;
    // the functions an open initialized, which close closes
    private int started;

    public TableFunctionArguments(Function... functions) {
        this.functions = new ObjList<>(functions);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    public @Nullable Throwable closeFunctions(@Nullable Throwable failure) {
        return Misc.freeObjListBestEffort(failure, functions);
    }

    public @Nullable Throwable release(@Nullable Throwable failure) {
        final int count = started;
        started = 0;
        return Function.cursorClosed(failure, functions, count);
    }

    /**
     * Initializes the arguments, and returns the scope of their evaluation, whose close closes them. A waiting step of a
     * batch open runs again after a wait, which opens the arguments again: there they stay open, a wait included, until
     * {@link #close}, so the evaluation the step runs again keeps what they bound.
     */
    public QuietCloseable open(SqlExecutionContext context) throws SqlException {
        try {
            for (int i = 0, n = functions.size(); i < n; i++) {
                // an init that throws can already own cursor state
                started = Math.max(started, i + 1);
                functions.getQuick(i).init(null, context);
            }
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable failure) {
            final int count = started;
            started = 0;
            Function.cursorClosed(failure, functions, count);
            throw failure;
        }
        return BatchOpen.current() != null ? KEPT_OPEN : this;
    }
}
