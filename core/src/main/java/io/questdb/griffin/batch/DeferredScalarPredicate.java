/*******************************************************************************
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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.ScalarCursorPredicate;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * A predicate over the values of scalar sub-queries that can wait for WAL progress. It opens them as it initializes,
 * which fixes what they wait for, and reads them with the first row that evaluates it, so that a query that reads no such
 * row does not wait. A wait suspends the read, and the next evaluation goes on where it waited.
 * <p>
 * The drivers of a stage that share the results of its scalar sub-queries, see {@link ExpressionPlanData.ScalarResults},
 * read them once, see {@link SharedRead}.
 */
public final class DeferredScalarPredicate extends BooleanFunction implements UnaryFunction {
    private final ScalarCursorPredicate predicate;
    private final SharedRead read;
    private SqlExecutionContext context;
    private boolean hasValues;
    // the wait for the driver that reads the sub-queries, null before the first one
    private @Nullable ProgressWait wait;

    /**
     * Defers the reads of {@code predicate}, the function of {@code expression}, which the drivers that build theirs
     * under {@code results} share.
     */
    public DeferredScalarPredicate(ScalarCursorPredicate predicate, BoundExpression expression, @Nullable ExpressionPlanData.ScalarResults results) {
        this.predicate = predicate;
        this.read = results != null ? results.shareRead(expression) : new SharedRead();
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(endRead(), predicate));
    }

    @Override
    public void cursorClosed() {
        CairoException.rethrowCleanupFailure(Function.cursorClosed(endRead(), predicate));
    }

    @Override
    public Function getArg() {
        return predicate;
    }

    @Override
    public boolean getBool(Record rec) {
        if (!hasValues) {
            read.load(this);
            if (read.owner != this) {
                read.owner.predicate.offerStateTo(predicate);
            }
            hasValues = true;
        }
        return predicate.getBool(rec);
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        context = executionContext;
        hasValues = false;
        if (read.owner == null) {
            read.owner = this;
        }
        if (read.owner == this) {
            read.open(symbolTableSource, executionContext);
        } else {
            // a predicate that inherits the values opens no sub-query
            read.owner.predicate.offerStateTo(predicate);
            predicate.init(symbolTableSource, executionContext);
        }
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public void offerStateTo(Function that) {
        // the predicates of the drivers share the read
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(predicate);
    }

    private @Nullable Throwable endRead() {
        final Throwable failure = Misc.freeBestEffort(null, wait);
        return read.owner == this ? read.end(failure) : failure;
    }

    /**
     * The one read of the sub-queries for the predicates of all drivers. The predicate that initializes first owns the
     * read: it opens the sub-queries, and holds the values, which the others copy. An execution opens its drivers one
     * after another, the first one always first, and releases them once none of them runs.
     */
    static final class SharedRead {
        private final AsyncQueryErrorState failure = new AsyncQueryErrorState();
        // the opened sub-queries, null for one that is read
        private final ObjList<RecordCursor> cursors = new ObjList<>();
        private final AsyncQueryProgressState progress = new AsyncQueryProgressState();
        // the state of the sub-query being read
        private boolean hasFirstRow;
        private boolean hasValue;
        private volatile boolean isComplete;
        private DeferredScalarPredicate owner;
        private int readCount;
        // the predicate that reads, also while a wait suspends it, as the pending wait belongs to its driver
        private DeferredScalarPredicate reader;

        private @Nullable Throwable end(@Nullable Throwable cleanupFailure) {
            cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, cursors);
            cursors.clear();
            failure.clear();
            hasFirstRow = false;
            hasValue = false;
            isComplete = false;
            reader = null;
            readCount = 0;
            return cleanupFailure;
        }

        /**
         * Reads the sub-queries for {@code caller} unless they are read. Where another driver reads them, the caller waits
         * for it, through a task wait when one is in scope, and otherwise in place.
         */
        private void load(DeferredScalarPredicate caller) {
            while (!isComplete) {
                final ProgressWait wait;
                synchronized (this) {
                    if (isComplete) {
                        return;
                    }
                    if (failure.hasError()) {
                        failure.throwError();
                    }
                    if (reader == null || reader == caller) {
                        reader = caller;
                        break;
                    }
                    if (caller.wait == null) {
                        caller.wait = new ProgressWait(progress);
                    }
                    wait = caller.wait;
                    wait.resume();
                    wait.of(caller.context);
                    // the reader signals its completion under the monitor
                    wait.observe();
                }
                wait.await();
            }
            if (isComplete) {
                return;
            }
            try {
                read();
            } catch (QueryPendingException pending) {
                throw pending;
            } catch (Throwable th) {
                synchronized (this) {
                    failure.setError(th);
                    progress.signalProgress();
                }
                throw th;
            }
            synchronized (this) {
                isComplete = true;
                progress.signalProgress();
            }
        }

        private void open(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            CairoException.rethrowCleanupFailure(end(null));
            for (int i = 0, n = owner.predicate.getScalarCount(); i < n; i++) {
                cursors.add(owner.predicate.openScalar(i, symbolTableSource, executionContext));
            }
        }

        private void read() {
            final ScalarCursorPredicate predicate = owner.predicate;
            for (int n = cursors.size(); readCount < n; readCount++) {
                final RecordCursor cursor = cursors.getQuick(readCount);
                if (!hasValue) {
                    hasFirstRow = cursor.hasNext();
                    try {
                        predicate.readScalarValue(readCount, hasFirstRow ? cursor.getRecord() : null);
                    } catch (SqlException e) {
                        throw CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
                    }
                    hasValue = true;
                }
                if (hasFirstRow && cursor.hasNext()) {
                    throw CairoException.nonCritical().position(predicate.getScalarPosition(readCount)).put("scalar sub-query returned more than one row");
                }
                hasValue = false;
                cursors.setQuick(readCount, null);
                cursor.close();
            }
        }
    }
}
