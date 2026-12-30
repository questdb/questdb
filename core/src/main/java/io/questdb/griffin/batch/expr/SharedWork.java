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

package io.questdb.griffin.batch.expr;

import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Work that several users need in an execution and one of them does, the first that asks for it, such as the read of a
 * sub-query. A wait suspends the work, which the same user goes on with. Any other user waits until it is done, through a
 * task wait when one is in scope, and otherwise in place. The users may run on several threads.
 */
final class SharedWork {
    private final AsyncQueryErrorState failure = new AsyncQueryErrorState();
    private final AsyncQueryProgressState progress;
    private volatile boolean isDone;
    // also while a wait suspends the work, as the pending wait belongs to its user
    private @Nullable User worker;

    /**
     * Work that signals its end through {@code progress}, which other work with the same users may signal too.
     */
    SharedWork(AsyncQueryProgressState progress) {
        this.progress = progress;
    }

    /**
     * Whether {@code user} has to do the work, or to go on with it after a wait, and then calls {@link #complete} or
     * {@link #fail}. Returns false once the work is done, and throws the failure of the user that did it.
     */
    boolean claim(User user) {
        while (!isDone) {
            final ProgressWait wait;
            synchronized (this) {
                if (isDone) {
                    return false;
                }
                if (failure.hasError()) {
                    failure.throwError();
                }
                if (worker == null || worker == user) {
                    worker = user;
                    return true;
                }
                // the worker signals its end under the monitor
                wait = user.observe(progress);
            }
            final Runnable observer = user.context.getCairoEngine().getBatchTestHooks().getSharedWorkWaitObserver();
            if (observer != null) {
                observer.run();
            }
            wait.await();
        }
        return false;
    }

    synchronized void complete() {
        worker = null;
        isDone = true;
        progress.signalProgress();
    }

    synchronized void fail(Throwable th) {
        worker = null;
        failure.setError(th);
        progress.signalProgress();
    }

    /**
     * Leaves work that {@code user} began and will not complete, as a wait suspended it, to the other users.
     */
    synchronized void leave(User user) {
        if (worker == user && !isDone) {
            worker = null;
            progress.signalProgress();
        }
    }

    /**
     * Makes the work undone, for the next execution.
     */
    synchronized void reset() {
        failure.clear();
        isDone = false;
        worker = null;
    }

    /**
     * One of the users, which waits for one work at a time.
     */
    static final class User implements QuietCloseable {
        private SqlExecutionContext context;
        // null before the first wait
        private @Nullable ProgressWait wait;

        /**
         * Ends the wait that suspended the user, if any.
         */
        @Override
        public void close() {
            Misc.free(wait);
        }

        void of(SqlExecutionContext context) {
            this.context = context;
        }

        private ProgressWait observe(AsyncQueryProgressState progress) {
            if (wait == null) {
                wait = new ProgressWait(progress);
            }
            wait.resume();
            wait.of(context);
            wait.observe();
            return wait;
        }
    }
}
